//go:build integration

package main

import (
	"context"
	"log"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/Ayush001verma/zomato-order-service/internal/messaging"
)

var testPool *pgxpool.Pool

func TestMain(m *testing.M) {
	os.Exit(runIntegrationTests(m))
}

func runIntegrationTests(m *testing.M) int {
	ctx := context.Background()
	files, err := filepath.Glob("../../migrations/*.sql")
	if err != nil || len(files) == 0 {
		log.Printf("no migrations: %v", err)
		return 1
	}
	ctr, err := postgres.Run(ctx, "postgres:16",
		postgres.WithDatabase("orders_db"),
		postgres.WithUsername("zomato"),
		postgres.WithPassword("zomato123"),
		postgres.WithInitScripts(files...),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).WithStartupTimeout(90*time.Second)),
	)
	if err != nil {
		log.Printf("start container: %v", err)
		return 1
	}
	defer testcontainers.TerminateContainer(ctr)
	url, err := ctr.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		log.Printf("connection string: %v", err)
		return 1
	}
	testPool, err = pgxpool.New(ctx, url)
	if err != nil {
		log.Printf("connect: %v", err)
		return 1
	}
	defer testPool.Close()
	return m.Run()
}

func outboxCount(t *testing.T, topic, key string) int {
	t.Helper()
	var n int
	if err := testPool.QueryRow(context.Background(),
		`SELECT count(*) FROM outbox WHERE topic=$1 AND event_key=$2`, topic, key).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestRecordPayment(t *testing.T) {
	ctx := context.Background()

	t.Run("success then duplicate", func(t *testing.T) {
		ev := messaging.OrderPlacedEvent{
			OrderID: "aaaaaaaa-0000-0000-0000-000000000001", CustomerID: "cust-1",
			RestaurantID: "rest-1", TotalAmountPaise: 68000,
		}
		res, err := recordPayment(ctx, testPool, ev)
		if err != nil || res != outcomeNew {
			t.Fatalf("got (%v, %v), want (outcomeNew, nil)", res, err)
		}
		res, err = recordPayment(ctx, testPool, ev)
		if err != nil || res != outcomeDuplicate {
			t.Fatalf("repeat got (%v, %v), want (outcomeDuplicate, nil)", res, err)
		}
		if got := outboxCount(t, messaging.TopicPaymentCompleted, ev.OrderID); got != 1 {
			t.Errorf("payment.completed rows = %d, want 1", got)
		}
	})

	t.Run("declined customer queues payment.failed only", func(t *testing.T) {
		ev := messaging.OrderPlacedEvent{
			OrderID: "aaaaaaaa-0000-0000-0000-000000000002", CustomerID: declineCustomer,
			RestaurantID: "rest-1", TotalAmountPaise: 68000,
		}
		res, err := recordPayment(ctx, testPool, ev)
		if err != nil || res != outcomeDeclined {
			t.Fatalf("got (%v, %v), want (outcomeDeclined, nil)", res, err)
		}
		if got := outboxCount(t, messaging.TopicPaymentFailed, ev.OrderID); got != 1 {
			t.Errorf("payment.failed rows = %d, want 1", got)
		}
		if got := outboxCount(t, messaging.TopicPaymentCompleted, ev.OrderID); got != 0 {
			t.Errorf("payment.completed rows = %d, want 0", got)
		}
	})
}
