package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"

	"github.com/Ayush001verma/zomato-order-service/internal/messaging"
)

const dlqTopic = "payment.completed.dlq"

type deadLetter struct {
	Reason          string    `json:"reason"`
	SourceTopic     string    `json:"source_topic"`
	SourcePartition int       `json:"source_partition"`
	SourceOffset    int64     `json:"source_offset"`
	Key             string    `json:"key"`
	Payload         string    `json:"payload"`
	FailedAt        time.Time `json:"failed_at"`
}

// sendToDLQ stores a rejected message, so it is not lost when we commit its offset.
func sendToDLQ(ctx context.Context, w *kafka.Writer, msg kafka.Message, reason string) error {
	body, err := json.Marshal(deadLetter{
		Reason:          reason,
		SourceTopic:     msg.Topic,
		SourcePartition: msg.Partition,
		SourceOffset:    msg.Offset,
		Key:             string(msg.Key),
		Payload:         string(msg.Value),
		FailedAt:        time.Now().UTC(),
	})
	if err != nil {
		return err
	}
	return w.WriteMessages(ctx, kafka.Message{Key: msg.Key, Value: body})
}

func main() {
	brokers := os.Getenv("KAFKA_BROKERS")
	if brokers == "" {
		brokers = "localhost:9092"
	}
	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		dbURL = "postgres://zomato:zomato123@localhost:5432/orders_db?sslmode=disable"
	}
	crashBeforeCommit := os.Getenv("CRASH_BEFORE_COMMIT") == "true"

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		log.Fatalf("db connect: %v", err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		log.Fatalf("db ping: %v", err)
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     strings.Split(brokers, ","),
		GroupID:     "restaurant-service",
		Topic:       messaging.TopicPaymentCompleted,
		StartOffset: kafka.FirstOffset,
	})
	defer reader.Close()

	dlq := &kafka.Writer{
		Addr:         kafka.TCP(strings.Split(brokers, ",")...),
		Topic:        dlqTopic,
		RequiredAcks: kafka.RequireOne,
		WriteTimeout: 2 * time.Second,
	}
	defer dlq.Close()

	log.Printf("restaurant-consumer started (crashBeforeCommit=%v)", crashBeforeCommit)

	for {
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			log.Printf("stopping: %v", err)
			return
		}

		var event messaging.PaymentCompletedEvent
		reason := ""
		if err := json.Unmarshal(msg.Value, &event); err != nil {
			reason = "undecodable: " + err.Error()
		} else if event.RestaurantID == "" || event.OrderID == "" {
			reason = "missing restaurant_id or order_id"
		}

		if reason != "" {
			// Permanently invalid: retrying can't fix it. Save it, then commit.
			if err := sendToDLQ(ctx, dlq, msg, reason); err != nil {
				log.Printf("could not write to %s, not committing: %v", dlqTopic, err)
				return
			}
			log.Printf("DEAD-LETTERED (%s) partition=%d offset=%d", reason, msg.Partition, msg.Offset)
			if err := reader.CommitMessages(ctx, msg); err != nil {
				log.Printf("commit failed: %v", err)
				return
			}
			continue
		}

		// The UNIQUE constraint on order_id decides who accepts this order.
		tag, err := pool.Exec(ctx,
			`INSERT INTO restaurant_orders (order_id)
			 VALUES ($1)
			 ON CONFLICT (order_id) DO NOTHING`,
			event.OrderID)
		if err != nil {
			// Do NOT commit: the event stays unread and is retried after restart.
			log.Printf("db error for order %s, will retry after restart: %v", event.OrderID, err)
			return
		}

		if tag.RowsAffected() == 1 {
			log.Printf("RESTAURANT: %s accepted order %s, start cooking (partition=%d offset=%d)",
				event.RestaurantID, event.OrderID, msg.Partition, msg.Offset)
		} else {
			log.Printf("DUPLICATE: order %s already accepted, skipping (partition=%d offset=%d)",
				event.OrderID, msg.Partition, msg.Offset)
		}

		if crashBeforeCommit {
			log.Println("simulated crash: handled but offset NOT committed")
			os.Exit(1)
		}

		if err := reader.CommitMessages(ctx, msg); err != nil {
			log.Printf("commit failed: %v", err)
			return
		}
	}
}
