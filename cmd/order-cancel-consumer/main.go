package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/segmentio/kafka-go"

	"github.com/Ayush001verma/zomato-order-service/internal/messaging"
	"github.com/Ayush001verma/zomato-order-service/internal/repository"
)

const dlqTopic = "payment.failed.dlq"

type deadLetter struct {
	Reason          string    `json:"reason"`
	SourceTopic     string    `json:"source_topic"`
	SourcePartition int       `json:"source_partition"`
	SourceOffset    int64     `json:"source_offset"`
	Key             string    `json:"key"`
	Payload         string    `json:"payload"`
	FailedAt        time.Time `json:"failed_at"`
}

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

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	pool, err := repository.NewPool(ctx, dbURL)
	if err != nil {
		log.Fatalf("db: %v", err)
	}
	defer pool.Close()

	repo := repository.NewOrderRepository(pool, nil) // nil cache: see caveat

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     strings.Split(brokers, ","),
		GroupID:     "order-cancel-service",
		Topic:       messaging.TopicPaymentFailed,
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

	log.Println("order-cancel-consumer started")

	for {
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			log.Printf("stopping: %v", err)
			return
		}

		reason := ""
		var event messaging.PaymentFailedEvent
		if err := json.Unmarshal(msg.Value, &event); err != nil {
			reason = "undecodable: " + err.Error()
		} else if event.OrderID == "" {
			reason = "missing order_id"
		} else {
			res, err := repo.CancelIfPlaced(ctx, event.OrderID, "payment failed: "+event.Reason)
			var pgErr *pgconn.PgError
			switch {
			case errors.Is(err, repository.ErrNotFound):
				reason = "unknown order"
			case errors.As(err, &pgErr) && pgErr.Code == "22P02":
				reason = "order_id is not a valid uuid"
			case err != nil:
				// Temporary problem: do NOT commit, Kafka will redeliver.
				log.Printf("db error for order %s, will retry after restart: %v", event.OrderID, err)
				return
			case res == repository.CancelDone:
				log.Printf("CANCELLED: order %s, order.cancelled queued (partition=%d offset=%d)",
					event.OrderID, msg.Partition, msg.Offset)
			case res == repository.CancelDuplicate:
				log.Printf("DUPLICATE: order %s already cancelled, skipping (partition=%d offset=%d)",
					event.OrderID, msg.Partition, msg.Offset)
			case res == repository.CancelRefused:
				reason = "order is no longer PLACED, needs a human"
			}
		}

		if reason != "" {
			if err := sendToDLQ(ctx, dlq, msg, reason); err != nil {
				log.Printf("could not write to %s, not committing: %v", dlqTopic, err)
				return
			}
			log.Printf("DEAD-LETTERED (%s) partition=%d offset=%d", reason, msg.Partition, msg.Offset)
		}

		if err := reader.CommitMessages(ctx, msg); err != nil {
			log.Printf("commit failed: %v", err)
			return
		}
	}
}
