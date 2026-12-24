package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/Ayush001verma/zomato-order-service/internal/messaging"
	"github.com/Ayush001verma/zomato-order-service/internal/model"
)

// ErrNotFound is returned when an order does not exist.
var ErrNotFound = errors.New("order not found")

// OrderRepository handles all database access for orders.
type OrderRepository struct {
	pool  *pgxpool.Pool
	cache *redis.Client // Optional: a nil cache makes reads go directly to Postgres.
}

// NewOrderRepository builds a repository with its database and optional cache clients.
func NewOrderRepository(pool *pgxpool.Pool, cache *redis.Client) *OrderRepository {
	return &OrderRepository{pool: pool, cache: cache}
}

// ListByCustomer returns a customer's most recent orders, newest first, with items.
func (r *OrderRepository) ListByCustomer(ctx context.Context, customerID string, limit int) ([]model.Order, error) {
	rows, err := r.pool.Query(ctx,
		`SELECT id::text, customer_id, restaurant_id, status, total_amount_paise, created_at, updated_at
		 FROM orders WHERE customer_id = $1 ORDER BY created_at DESC, id DESC LIMIT $2`,
		customerID, limit)
	if err != nil {
		return nil, fmt.Errorf("list orders: %w", err)
	}
	orders := []model.Order{}
	for rows.Next() {
		var o model.Order
		var status string
		if err := rows.Scan(&o.ID, &o.CustomerID, &o.RestaurantID, &status,
			&o.TotalAmountPaise, &o.CreatedAt, &o.UpdatedAt); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan order: %w", err)
		}
		o.Status = model.OrderStatus(status)
		o.Items = []model.OrderItem{}
		orders = append(orders, o)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read orders: %w", err)
	}
	if len(orders) == 0 {
		return orders, nil
	}

	ids := make([]string, len(orders))
	index := make(map[string]int, len(orders))
	for i, o := range orders {
		ids[i] = o.ID
		index[o.ID] = i
	}
	itemRows, err := r.pool.Query(ctx,
		`SELECT order_id::text, id, item_id, name, quantity, unit_price_paise
		 FROM order_items WHERE order_id::text = ANY($1) ORDER BY id`, ids)
	if err != nil {
		return nil, fmt.Errorf("list order items: %w", err)
	}
	defer itemRows.Close()
	for itemRows.Next() {
		var orderID string
		var it model.OrderItem
		if err := itemRows.Scan(&orderID, &it.ID, &it.ItemID, &it.Name, &it.Quantity, &it.UnitPricePaise); err != nil {
			return nil, fmt.Errorf("scan item: %w", err)
		}
		i := index[orderID]
		orders[i].Items = append(orders[i].Items, it)
	}
	return orders, itemRows.Err()
}

// Create saves an order and all its items in one transaction.
// On success it fills in the DB-generated fields (IDs and timestamps).
func (r *OrderRepository) Create(ctx context.Context, o *model.Order) error {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	// If we return early with an error, this undoes everything.
	// If Commit already succeeded, this does nothing.
	defer tx.Rollback(ctx)

	// Insert the order row. The DB generates id, created_at, and updated_at.
	var key any // nil becomes SQL NULL when the client sent no key
	if o.IdempotencyKey != "" {
		key = o.IdempotencyKey
	}

	err = tx.QueryRow(ctx,
		`INSERT INTO orders (customer_id, restaurant_id, status, total_amount_paise, idempotency_key)
		 VALUES ($1, $2, $3, $4, $5)
		 RETURNING id::text, created_at, updated_at`,
		o.CustomerID, o.RestaurantID, string(o.Status), o.TotalAmountPaise, key,
	).Scan(&o.ID, &o.CreatedAt, &o.UpdatedAt)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" && o.IdempotencyKey != "" {
			// Unique violation: this key was already used. Return that order.
			_ = tx.Rollback(ctx)
			existing, getErr := r.GetByIdempotencyKey(ctx, o.IdempotencyKey)
			if getErr != nil {
				return fmt.Errorf("load existing order: %w", getErr)
			}
			*o = *existing
			o.Replayed = true
			return nil
		}
		return fmt.Errorf("insert order: %w", err)
	}

	// Insert each item, linked to the order by order_id.
	for i := range o.Items {
		item := &o.Items[i]
		err = tx.QueryRow(ctx,
			`INSERT INTO order_items (order_id, item_id, name, quantity, unit_price_paise)
			 VALUES ($1, $2, $3, $4, $5)
			 RETURNING id`,
			o.ID, item.ItemID, item.Name, item.Quantity, item.UnitPricePaise,
		).Scan(&item.ID)
		if err != nil {
			return fmt.Errorf("insert order item: %w", err)
		}
	}

	// Outbox: record the event in the SAME transaction as the order.
	body, err := json.Marshal(messaging.OrderPlacedEvent{
		OrderID:          o.ID,
		CustomerID:       o.CustomerID,
		RestaurantID:     o.RestaurantID,
		TotalAmountPaise: o.TotalAmountPaise,
		PlacedAt:         o.CreatedAt,
	})
	if err != nil {
		return fmt.Errorf("marshal order.placed event: %w", err)
	}
	_, err = tx.Exec(ctx,
		`INSERT INTO outbox (topic, event_key, payload)
		 VALUES ($1, $2, $3)`,
		messaging.TopicOrderPlaced, o.ID, string(body))
	if err != nil {
		return fmt.Errorf("insert outbox row: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit transaction: %w", err)
	}
	return nil
}

// GetByID loads one order together with its items.
func (r *OrderRepository) getFromDB(ctx context.Context, id string) (*model.Order, error) {
	var o model.Order
	var status string

	err := r.pool.QueryRow(ctx,
		`SELECT id::text, customer_id, restaurant_id, status, total_amount_paise, created_at, updated_at
		 FROM orders WHERE id = $1::uuid`,
		id,
	).Scan(&o.ID, &o.CustomerID, &o.RestaurantID, &status, &o.TotalAmountPaise, &o.CreatedAt, &o.UpdatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("select order: %w", err)
	}
	o.Status = model.OrderStatus(status)

	rows, err := r.pool.Query(ctx,
		`SELECT id, item_id, name, quantity, unit_price_paise
		 FROM order_items WHERE order_id = $1::uuid ORDER BY id`,
		id,
	)
	if err != nil {
		return nil, fmt.Errorf("select order items: %w", err)
	}
	defer rows.Close()

	o.Items = []model.OrderItem{}
	for rows.Next() {
		var it model.OrderItem
		if err := rows.Scan(&it.ID, &it.ItemID, &it.Name, &it.Quantity, &it.UnitPricePaise); err != nil {
			return nil, fmt.Errorf("scan order item: %w", err)
		}
		o.Items = append(o.Items, it)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate order items: %w", err)
	}

	return &o, nil
}

// UpdateStatus changes an order's status inside one transaction.
// It locks the order row, so two requests can't change it at the same time.
// The decide function receives the current status and returns an error to refuse the change.
func (r *OrderRepository) UpdateStatus(
	ctx context.Context,
	id string,
	newStatus model.OrderStatus,
	decide func(current model.OrderStatus) error,
) error {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	var current string
	err = tx.QueryRow(ctx,
		`SELECT status FROM orders WHERE id = $1::uuid FOR UPDATE`, id,
	).Scan(&current)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		return fmt.Errorf("lock order: %w", err)
	}

	if err := decide(model.OrderStatus(current)); err != nil {
		return err
	}

	var changedAt time.Time
	err = tx.QueryRow(ctx,
		`UPDATE orders SET status = $1, updated_at = now() WHERE id = $2::uuid RETURNING updated_at`,
		string(newStatus), id,
	).Scan(&changedAt)
	if err != nil {
		return fmt.Errorf("update status: %w", err)
	}

	body, err := json.Marshal(messaging.OrderStatusChangedEvent{
		OrderID:        id,
		PreviousStatus: current,
		Status:         string(newStatus),
		ChangedAt:      changedAt,
	})
	if err != nil {
		return fmt.Errorf("marshal order.status_changed event: %w", err)
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO outbox (topic, event_key, payload) VALUES ($1, $2, $3)`,
		messaging.TopicOrderStatusChanged, id, string(body),
	); err != nil {
		return fmt.Errorf("insert order.status_changed outbox row: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit transaction: %w", err)
	}

	// The cached copy is now stale, so remove it (best effort).
	if r.cache != nil {
		r.cache.Del(ctx, orderCacheKey(id))
	}
	return nil
}

// GetByIdempotencyKey loads the order that was created with the given key.
func (r *OrderRepository) GetByIdempotencyKey(ctx context.Context, key string) (*model.Order, error) {
	var id string
	err := r.pool.QueryRow(ctx,
		`SELECT id::text FROM orders WHERE idempotency_key = $1`, key,
	).Scan(&id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("select by idempotency key: %w", err)
	}
	return r.GetByID(ctx, id)
}

// Keep cached orders for one minute so a missed invalidation cannot leave data stale forever.
const orderCacheTTL = 60 * time.Second

// Prefix order IDs so their Redis keys are easy to identify and don't overlap other data.
func orderCacheKey(id string) string { return "order:" + id }

// GetByID reads from Redis first, then falls back to Postgres (cache-aside).
func (r *OrderRepository) GetByID(ctx context.Context, id string) (*model.Order, error) {
	if r.cache != nil {
		data, err := r.cache.Get(ctx, orderCacheKey(id)).Bytes()
		if err == nil {
			var o model.Order
			if json.Unmarshal(data, &o) == nil {
				return &o, nil // Cache hit: return immediately without querying Postgres.
			}
		}
		// A miss, Redis error, or invalid JSON is treated as a cache miss; Postgres is authoritative.
	}

	// Load from Postgres on a cache miss (or when caching is disabled).
	o, err := r.getFromDB(ctx, id)
	if err != nil {
		return nil, err
	}

	if r.cache != nil {
		if data, err := json.Marshal(o); err == nil {
			// Populate the cache for the next request; Redis write failures don't fail this read.
			r.cache.Set(ctx, orderCacheKey(id), data, orderCacheTTL) // best effort
		}
	}
	return o, nil
}

// CancelResult says what CancelIfPlaced did.
type CancelResult int

const (
	CancelDone      CancelResult = iota // PLACED -> CANCELLED, event queued
	CancelDuplicate                     // already CANCELLED, nothing to do
	CancelRefused                       // any other status: needs a human
)

// CancelIfPlaced cancels a PLACED order and queues an order.cancelled outbox row
// in the SAME transaction. It returns ErrNotFound for an unknown order.
func (r *OrderRepository) CancelIfPlaced(ctx context.Context, id, reason string) (CancelResult, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	var current string
	err = tx.QueryRow(ctx,
		`SELECT status FROM orders WHERE id = $1::uuid FOR UPDATE`, id,
	).Scan(&current)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, ErrNotFound
		}
		return 0, fmt.Errorf("lock order: %w", err)
	}

	switch model.OrderStatus(current) {
	case model.StatusCancelled:
		return CancelDuplicate, nil
	case model.StatusPlaced:
		// continue below
	default:
		return CancelRefused, nil
	}

	if _, err := tx.Exec(ctx,
		`UPDATE orders SET status = $1, updated_at = now() WHERE id = $2::uuid`,
		string(model.StatusCancelled), id); err != nil {
		return 0, fmt.Errorf("update status: %w", err)
	}

	body, err := json.Marshal(map[string]any{
		"order_id":     id,
		"reason":       reason,
		"cancelled_at": time.Now().UTC(),
	})
	if err != nil {
		return 0, fmt.Errorf("marshal order.cancelled: %w", err)
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO outbox (topic, event_key, payload) VALUES ($1, $2, $3)`,
		"order.cancelled", id, string(body)); err != nil {
		return 0, fmt.Errorf("insert outbox row: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit transaction: %w", err)
	}

	if r.cache != nil {
		r.cache.Del(ctx, orderCacheKey(id)) // cached copy is stale now
	}
	return CancelDone, nil
}
