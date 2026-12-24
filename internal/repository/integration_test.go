//go:build integration

package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
	"github.com/Ayush001verma/zomato-order-service/internal/model"
)

var testPool *pgxpool.Pool

// TestMain starts one Postgres container for all tests in this package.
func TestMain(m *testing.M) {
	ctx := context.Background()

	files, err := filepath.Glob("../../migrations/*.sql")
	if err != nil || len(files) == 0 {
		log.Fatalf("no migration files found: %v", err)
	}

	ctr, err := postgres.Run(ctx, "postgres:16",
		postgres.WithDatabase("orders_db"),
		postgres.WithUsername("zomato"),
		postgres.WithPassword("zomato123"),
		postgres.WithInitScripts(files...),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).
				WithStartupTimeout(90*time.Second)),
	)
	if err != nil {
		log.Fatalf("start postgres container: %v", err)
	}

	url, err := ctr.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		log.Fatalf("connection string: %v", err)
	}
	testPool, err = NewPool(ctx, url)
	if err != nil {
		log.Fatalf("connect: %v", err)
	}

	code := m.Run()
	testPool.Close()
	_ = testcontainers.TerminateContainer(ctr)
	os.Exit(code)
}

func newTestOrder(key string) *model.Order {
	return &model.Order{
		CustomerID:       "cust-test",
		RestaurantID:     "rest-test",
		Status:           model.StatusPlaced,
		IdempotencyKey:   key,
		TotalAmountPaise: 68000,
		Items: []model.OrderItem{
			{ItemID: "item-1", Name: "Paneer Tikka", Quantity: 2, UnitPricePaise: 25000},
			{ItemID: "item-2", Name: "Butter Naan", Quantity: 3, UnitPricePaise: 6000},
		},
	}
}

func countOutbox(t *testing.T, topic, key string) int {
	t.Helper()
	var n int
	err := testPool.QueryRow(context.Background(),
		`SELECT count(*) FROM outbox WHERE topic = $1 AND event_key = $2`, topic, key).Scan(&n)
	if err != nil {
		t.Fatalf("count outbox: %v", err)
	}
	return n
}

func orderStatus(t *testing.T, id string) string {
	t.Helper()
	var s string
	err := testPool.QueryRow(context.Background(),
		`SELECT status FROM orders WHERE id = $1::uuid`, id).Scan(&s)
	if err != nil {
		t.Fatalf("read status: %v", err)
	}
	return s
}

func TestCreate_WritesOrderItemsAndOutboxTogether(t *testing.T) {
	repo := NewOrderRepository(testPool, nil)
	o := newTestOrder("it-create-1")

	if err := repo.Create(context.Background(), o); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if o.ID == "" || o.Replayed {
		t.Fatalf("expected a new order with an id, got id=%q replayed=%v", o.ID, o.Replayed)
	}
	if got := countOutbox(t, "order.placed", o.ID); got != 1 {
		t.Errorf("outbox rows for order.placed = %d, want 1", got)
	}
	var items int
	if err := testPool.QueryRow(context.Background(),
		`SELECT count(*) FROM order_items WHERE order_id = $1::uuid`, o.ID).Scan(&items); err != nil {
		t.Fatalf("count items: %v", err)
	}
	if items != 2 {
		t.Errorf("order_items = %d, want 2", items)
	}
}

func TestCreate_SameIdempotencyKeyReturnsSameOrderAndOneOutboxRow(t *testing.T) {
	repo := NewOrderRepository(testPool, nil)

	first := newTestOrder("it-idem-1")
	if err := repo.Create(context.Background(), first); err != nil {
		t.Fatalf("first Create: %v", err)
	}
	second := newTestOrder("it-idem-1")
	if err := repo.Create(context.Background(), second); err != nil {
		t.Fatalf("second Create: %v", err)
	}

	if second.ID != first.ID {
		t.Errorf("replay returned id %s, want %s", second.ID, first.ID)
	}
	if !second.Replayed {
		t.Errorf("replay should set Replayed = true")
	}
	if got := countOutbox(t, "order.placed", first.ID); got != 1 {
		t.Errorf("outbox rows = %d, want exactly 1", got)
	}
}

func TestCancelIfPlaced(t *testing.T) {
	repo := NewOrderRepository(testPool, nil)
	ctx := context.Background()

	t.Run("placed order is cancelled and event queued", func(t *testing.T) {
		o := newTestOrder("it-cancel-1")
		if err := repo.Create(ctx, o); err != nil {
			t.Fatal(err)
		}
		res, err := repo.CancelIfPlaced(ctx, o.ID, "test")
		if err != nil || res != CancelDone {
			t.Fatalf("got (%v, %v), want (CancelDone, nil)", res, err)
		}
		if s := orderStatus(t, o.ID); s != "CANCELLED" {
			t.Errorf("status = %s, want CANCELLED", s)
		}
		if got := countOutbox(t, "order.cancelled", o.ID); got != 1 {
			t.Errorf("order.cancelled rows = %d, want 1", got)
		}

		res, err = repo.CancelIfPlaced(ctx, o.ID, "test")
		if err != nil || res != CancelDuplicate {
			t.Fatalf("repeat got (%v, %v), want (CancelDuplicate, nil)", res, err)
		}
		if got := countOutbox(t, "order.cancelled", o.ID); got != 1 {
			t.Errorf("after duplicate, order.cancelled rows = %d, want 1", got)
		}
	})

	t.Run("confirmed order is refused and left alone", func(t *testing.T) {
		o := newTestOrder("it-cancel-2")
		if err := repo.Create(ctx, o); err != nil {
			t.Fatal(err)
		}
		if _, err := testPool.Exec(ctx,
			`UPDATE orders SET status = 'CONFIRMED' WHERE id = $1::uuid`, o.ID); err != nil {
			t.Fatal(err)
		}
		res, err := repo.CancelIfPlaced(ctx, o.ID, "test")
		if err != nil || res != CancelRefused {
			t.Fatalf("got (%v, %v), want (CancelRefused, nil)", res, err)
		}
		if s := orderStatus(t, o.ID); s != "CONFIRMED" {
			t.Errorf("status = %s, want CONFIRMED", s)
		}
		if got := countOutbox(t, "order.cancelled", o.ID); got != 0 {
			t.Errorf("order.cancelled rows = %d, want 0", got)
		}
	})

	t.Run("unknown order returns ErrNotFound", func(t *testing.T) {
		_, err := repo.CancelIfPlaced(ctx, "44444444-4444-4444-4444-444444444444", "test")
		if !errors.Is(err, ErrNotFound) {
			t.Errorf("err = %v, want ErrNotFound", err)
		}
	})
}

func TestUpdateStatus_RefusesIllegalTransition(t *testing.T) {
	repo := NewOrderRepository(testPool, nil)
	ctx := context.Background()

	o := newTestOrder("it-status-1")
	if err := repo.Create(ctx, o); err != nil {
		t.Fatal(err)
	}
	refuse := fmt.Errorf("refused by test")
	err := repo.UpdateStatus(ctx, o.ID, model.StatusDelivered, func(cur model.OrderStatus) error {
		if !model.CanTransition(cur, model.StatusDelivered) {
			return refuse
		}
		return nil
	})
	if !errors.Is(err, refuse) {
		t.Fatalf("err = %v, want the refusal", err)
	}
	if s := orderStatus(t, o.ID); s != "PLACED" {
		t.Errorf("status = %s, want PLACED (unchanged)", s)
	}
	if got := countOutbox(t, messaging.TopicOrderStatusChanged, o.ID); got != 0 {
		t.Errorf("order.status_changed rows = %d, want 0", got)
	}
}

func TestUpdateStatus_WritesStatusChangedOutbox(t *testing.T) {
	repo := NewOrderRepository(testPool, nil)
	ctx := context.Background()

	o := newTestOrder("it-status-2")
	if err := repo.Create(ctx, o); err != nil {
		t.Fatal(err)
	}
	err := repo.UpdateStatus(ctx, o.ID, model.StatusConfirmed, func(current model.OrderStatus) error {
		if !model.CanTransition(current, model.StatusConfirmed) {
			return model.ErrInvalidTransition
		}
		return nil
	})
	if err != nil {
		t.Fatalf("UpdateStatus: %v", err)
	}
	if s := orderStatus(t, o.ID); s != "CONFIRMED" {
		t.Errorf("status = %s, want CONFIRMED", s)
	}
	if got := countOutbox(t, messaging.TopicOrderStatusChanged, o.ID); got != 1 {
		t.Fatalf("order.status_changed rows = %d, want 1", got)
	}

	var payload string
	if err := testPool.QueryRow(ctx,
		`SELECT payload::text FROM outbox WHERE topic = $1 AND event_key = $2`,
		messaging.TopicOrderStatusChanged, o.ID).Scan(&payload); err != nil {
		t.Fatalf("read status-changed payload: %v", err)
	}
	var event messaging.OrderStatusChangedEvent
	if err := json.Unmarshal([]byte(payload), &event); err != nil {
		t.Fatalf("decode status-changed payload: %v", err)
	}
	if event.OrderID != o.ID || event.PreviousStatus != "PLACED" || event.Status != "CONFIRMED" || event.ChangedAt.IsZero() {
		t.Errorf("unexpected status-changed event: %+v", event)
	}
}
