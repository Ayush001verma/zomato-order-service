package outbox

import (
	"context"
	"encoding/json"
	"log"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/segmentio/kafka-go"
)

const (
	maxAttempts = 5
	dlqTopic    = "outbox.dlq"
)

var outboxPending = promauto.NewGauge(prometheus.GaugeOpts{
	Name: "outbox_pending_rows",
	Help: "Outbox rows not yet published and not dead.",
})

func (r *Relay) updateBacklog(ctx context.Context) {
	var n int64
	if err := r.pool.QueryRow(ctx,
		`SELECT count(*) FROM outbox WHERE published_at IS NULL AND dead_at IS NULL`).Scan(&n); err == nil {
		outboxPending.Set(float64(n))
	}
}

// Relay copies unpublished outbox rows to Kafka, with retries and a dead-letter topic.
type Relay struct {
	pool     *pgxpool.Pool
	writer   *kafka.Writer
	interval time.Duration
	batch    int
}

// NewRelay builds a relay. brokers is a comma-separated list like "kafka:9094".
func NewRelay(pool *pgxpool.Pool, brokers string) *Relay {
	return &Relay{
		pool: pool,
		writer: &kafka.Writer{
			Addr:         kafka.TCP(strings.Split(brokers, ",")...),
			Balancer:     &kafka.Hash{}, // same key -> same partition
			RequiredAcks: kafka.RequireOne,
			WriteTimeout: 2 * time.Second,
			// No Topic here: each outbox row carries its own topic.
		},
		interval: time.Second,
		batch:    20,
	}
}

// Run publishes due rows until ctx is cancelled.
func (r *Relay) Run(ctx context.Context) {
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.updateBacklog(ctx)
			for {
				n, err := r.publishBatch(ctx)
				if err != nil {
					log.Printf("outbox relay: %v", err)
					break
				}
				if n < r.batch {
					break
				}
			}
		}
	}
}

type pendingRow struct {
	id       int64
	topic    string
	key      string
	payload  string
	attempts int
}

// backoff returns how long to wait after the nth failed attempt: 1s, 2s, 4s, 8s ... max 30s.
func backoff(attempts int) time.Duration {
	const maxWait = 30 * time.Second
	if attempts < 1 {
		attempts = 1
	}
	if attempts > 5 { // 1s << 5 = 32s already exceeds the cap, so stop shifting
		return maxWait
	}
	d := time.Second << uint(attempts-1)
	if d > maxWait {
		d = maxWait
	}
	return d
}

// publishBatch handles up to r.batch due rows and returns how many it looked at.
func (r *Relay) publishBatch(ctx context.Context) (int, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)

	// Only the earliest unpublished row per (topic, key) is eligible,
	// so one order's events can never overtake each other.
	rows, err := tx.Query(ctx,
		`SELECT o.id, o.topic, o.event_key, o.payload::text, o.attempts
		 FROM outbox o
		 WHERE o.published_at IS NULL
		   AND o.dead_at IS NULL
		   AND o.next_attempt_at <= now()
		   AND NOT EXISTS (
		       SELECT 1 FROM outbox e
		       WHERE e.topic = o.topic
		         AND e.event_key = o.event_key
		         AND e.id < o.id
		         AND e.published_at IS NULL
		         AND e.dead_at IS NULL)
		 ORDER BY o.id
		 LIMIT $1
		 FOR UPDATE OF o SKIP LOCKED`, r.batch)
	if err != nil {
		return 0, err
	}
	var pending []pendingRow
	for rows.Next() {
		var p pendingRow
		if err := rows.Scan(&p.id, &p.topic, &p.key, &p.payload, &p.attempts); err != nil {
			rows.Close()
			return 0, err
		}
		pending = append(pending, p)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if len(pending) == 0 {
		return 0, nil
	}

	var done []int64
	for _, p := range pending {
		werr := r.writer.WriteMessages(ctx, kafka.Message{
			Topic: p.topic,
			Key:   []byte(p.key),
			Value: []byte(p.payload),
		})
		if werr == nil {
			done = append(done, p.id)
			continue
		}
		if ctx.Err() != nil {
			return 0, ctx.Err() // shutting down: don't count this as a failure
		}

		attempts := p.attempts + 1
		log.Printf("outbox relay: row %d (%s) attempt %d failed: %v", p.id, p.topic, attempts, werr)

		if attempts >= maxAttempts {
			if derr := r.sendToDLQ(ctx, p, attempts, werr); derr == nil {
				if _, err := tx.Exec(ctx,
					`UPDATE outbox SET attempts = $2, last_error = $3, dead_at = now() WHERE id = $1`,
					p.id, attempts, werr.Error()); err != nil {
					return 0, err
				}
				log.Printf("outbox relay: row %d moved to %s", p.id, dlqTopic)
				continue
			} else {
				// DLQ publish failed too (Kafka likely down): keep the row alive and back off.
				log.Printf("outbox relay: row %d could not reach %s: %v", p.id, dlqTopic, derr)
			}
		}

		if _, err := tx.Exec(ctx,
			`UPDATE outbox
			 SET attempts = $2, last_error = $3,
			     next_attempt_at = now() + make_interval(secs => $4)
			 WHERE id = $1`,
			p.id, attempts, werr.Error(), backoff(attempts).Seconds()); err != nil {
			return 0, err
		}
	}

	if len(done) > 0 {
		if _, err := tx.Exec(ctx,
			`UPDATE outbox SET published_at = now() WHERE id = ANY($1)`, done); err != nil {
			return 0, err
		}
	}
	// Commit even when every row failed, so the attempt counters are saved.
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return len(pending), nil
}

type deadLetter struct {
	OutboxID int64           `json:"outbox_id"`
	Topic    string          `json:"topic"`
	Key      string          `json:"key"`
	Payload  json.RawMessage `json:"payload"`
	Attempts int             `json:"attempts"`
	Error    string          `json:"error"`
	FailedAt time.Time       `json:"failed_at"`
}

func (r *Relay) sendToDLQ(ctx context.Context, p pendingRow, attempts int, cause error) error {
	body, err := json.Marshal(deadLetter{
		OutboxID: p.id,
		Topic:    p.topic,
		Key:      p.key,
		Payload:  json.RawMessage(p.payload),
		Attempts: attempts,
		Error:    cause.Error(),
		FailedAt: time.Now().UTC(),
	})
	if err != nil {
		return err
	}
	return r.writer.WriteMessages(ctx, kafka.Message{
		Topic: dlqTopic,
		Key:   []byte(p.key),
		Value: body,
	})
}

// Close flushes and closes the Kafka connection.
func (r *Relay) Close() error {
	return r.writer.Close()
}
