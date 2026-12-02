package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"

	"github.com/Ayush001verma/zomato-order-service/internal/messaging"
)

type outcome int

const (
	outcomeNew outcome = iota
	outcomeDeclined
	outcomeDuplicate
)

// declineCustomer is a simulated rule: this customer's card is always declined.
const declineCustomer = "cust-decline"

// recordPayment saves the payment row and its outbox event in ONE transaction.
func recordPayment(ctx context.Context, pool *pgxpool.Pool, event messaging.OrderPlacedEvent) (outcome, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin: %w", err)
	}
	defer tx.Rollback(ctx) // does nothing after a successful Commit

	declined := event.CustomerID == declineCustomer
	status := "SUCCESS"
	if declined {
		status = "FAILED"
	}

	tag, err := tx.Exec(ctx,
		`INSERT INTO payments (order_id, amount_paise, status)
		 VALUES ($1, $2, $3)
		 ON CONFLICT (order_id) DO NOTHING`,
		event.OrderID, event.TotalAmountPaise, status)
	if err != nil {
		return 0, fmt.Errorf("insert payment: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return outcomeDuplicate, nil // its outbox row was committed with it
	}

	var topic string
	var body []byte
	if declined {
		topic = messaging.TopicPaymentFailed
		body, err = json.Marshal(messaging.PaymentFailedEvent{
			OrderID:     event.OrderID,
			AmountPaise: event.TotalAmountPaise,
			Reason:      "card declined (simulated)",
			FailedAt:    time.Now().UTC(),
		})
	} else {
		topic = messaging.TopicPaymentCompleted
		body, err = json.Marshal(messaging.PaymentCompletedEvent{
			OrderID:      event.OrderID,
			RestaurantID: event.RestaurantID,
			AmountPaise:  event.TotalAmountPaise,
			Status:       "SUCCESS",
			CompletedAt:  time.Now().UTC(),
		})
	}
	if err != nil {
		return 0, fmt.Errorf("marshal event: %w", err)
	}

	if _, err := tx.Exec(ctx,
		`INSERT INTO outbox (topic, event_key, payload) VALUES ($1, $2, $3)`,
		topic, event.OrderID, string(body)); err != nil {
		return 0, fmt.Errorf("insert outbox: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit: %w", err)
	}
	if declined {
		return outcomeDeclined, nil
	}
	return outcomeNew, nil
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
		GroupID:     "payment-service",
		Topic:       messaging.TopicOrderPlaced,
		StartOffset: kafka.FirstOffset,
	})
	defer reader.Close()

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

		res, err := recordPayment(ctx, pool, event)
		if err != nil {
			// Do not commit: nothing was saved, so a retry can do it all again.
			log.Printf("db error for order %s, will retry after restart: %v", event.OrderID, err)
			return
		}

		switch res {
		case outcomeNew:
			log.Printf("PAYMENT: charged Rs %.2f for order %s, payment.completed queued in outbox (partition=%d offset=%d)",
				float64(event.TotalAmountPaise)/100, event.OrderID, msg.Partition, msg.Offset)
		case outcomeDeclined:
			log.Printf("DECLINED: order %s, payment.failed queued in outbox (partition=%d offset=%d)",
				event.OrderID, msg.Partition, msg.Offset)
		case outcomeDuplicate:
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
