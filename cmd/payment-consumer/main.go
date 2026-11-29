package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"

	"github.com/Ayush001verma/zomato-order-service/internal/messaging"
)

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
		GroupID:     "payment-service",
		Topic:       messaging.TopicOrderPlaced,
		StartOffset: kafka.FirstOffset,
	})
	defer reader.Close()

	producer := messaging.NewPaymentProducer(brokers)
	defer producer.Close()

	log.Printf("payment-consumer started (crashBeforeCommit=%v)", crashBeforeCommit)

	for {
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			log.Printf("stopping: %v", err)
			return
		}

		var event messaging.OrderPlacedEvent
		if err := json.Unmarshal(msg.Value, &event); err != nil {
			log.Printf("bad message at partition=%d offset=%d: %v", msg.Partition, msg.Offset, err)
			_ = reader.CommitMessages(ctx, msg)
			continue
		}

		// The UNIQUE constraint on order_id decides who handles this order.
		tag, err := pool.Exec(ctx,
			`INSERT INTO payments (order_id, amount_paise)
			 VALUES ($1, $2)
			 ON CONFLICT (order_id) DO NOTHING`,
			event.OrderID, event.TotalAmountPaise)
		if err != nil {
			// Do not commit: the event stays unread and will be retried.
			log.Printf("db error for order %s, will retry after restart: %v", event.OrderID, err)
			return
		}

		if tag.RowsAffected() == 1 {
			log.Printf("PAYMENT: charged Rs %.2f for order %s (partition=%d offset=%d)",
				float64(event.TotalAmountPaise)/100, event.OrderID, msg.Partition, msg.Offset)

			// Simple version: publish after the insert. If this fails we only warn.
			if err := producer.PublishPaymentCompleted(ctx, event.OrderID, event.RestaurantID, event.TotalAmountPaise); err != nil {
				log.Printf("WARNING: payment for order %s saved but payment.completed not published: %v", event.OrderID, err)
			} else {
				log.Printf("published payment.completed for order %s", event.OrderID)
			}
		} else {
			log.Printf("DUPLICATE: order %s already handled, skipping (partition=%d offset=%d)",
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
