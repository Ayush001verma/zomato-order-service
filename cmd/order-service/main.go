// package main

// import (
// 	"encoding/json"
// 	"log"
// 	"net/http"
// )

// func main() {
// 	mux := http.NewServeMux()

// 	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
// 		w.Header().Set("Content-Type", "application/json")
// 		json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
// 	})

// 	addr := ":8080"
// 	log.Printf("order-service listening on %s", addr)

// 	if err := http.ListenAndServe(addr, mux); err != nil {
// 		log.Fatal(err)
// 	}
// }

// updated

package main

import (
	"context"
	"encoding/json"
	"log"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/Ayush001verma/zomato-order-service/internal/handler"
	"github.com/Ayush001verma/zomato-order-service/internal/outbox"
	"github.com/Ayush001verma/zomato-order-service/internal/repository"
	"github.com/Ayush001verma/zomato-order-service/internal/service"
)

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func main() {
	// JSON logs also include existing log.Printf calls.
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	ctx := context.Background()

	databaseURL := getEnv("DATABASE_URL",
		"postgres://zomato:zomato123@localhost:5432/orders_db?sslmode=disable")

	pool, err := repository.NewPool(ctx, databaseURL)
	if err != nil {
		log.Fatalf("cannot connect to database: %v", err)
	}
	defer pool.Close()
	log.Println("connected to postgres")

	redisAddr := getEnv("REDIS_ADDR", "localhost:6379")
	rdb, err := repository.NewRedisClient(ctx, redisAddr)
	if err != nil {
		log.Printf("WARNING: redis unavailable, running without cache: %v", err)
	} else {
		log.Println("connected to redis")
	}
	defer rdb.Close()

	mux := http.NewServeMux()

	// Wire the layers together: pool -> repository -> service -> handler.
	orderRepo := repository.NewOrderRepository(pool, rdb) // The repository uses Redis for optional order caching.
	kafkaBrokers := getEnv("KAFKA_BROKERS", "localhost:9092")

	// Outbox relay: publishes pending outbox rows to Kafka in the background.
	relay := outbox.NewRelay(pool, kafkaBrokers)
	defer relay.Close()
	go relay.Run(ctx)

	orderSvc := service.NewOrderService(orderRepo)
	orderHandler := handler.NewOrderHandler(orderSvc, rdb)
	orderHandler.RegisterRoutes(mux)

	mux.Handle("GET /metrics", promhttp.Handler())

	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")

		pingCtx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()

		if err := pool.Ping(pingCtx); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			json.NewEncoder(w).Encode(map[string]string{"status": "unhealthy", "db": "down"})
			return
		}

		json.NewEncoder(w).Encode(map[string]string{"status": "ok", "db": "up"})
	})

	addr := ":8080"
	log.Printf("order-service listening on %s", addr)

	if err := http.ListenAndServe(addr, handler.RequestLog(handler.CORS(getEnv("CORS_ORIGIN", "*"), handler.Metrics(mux)))); err != nil {
		log.Fatal(err)
	}
}
