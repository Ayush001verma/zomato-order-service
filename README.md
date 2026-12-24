![CI](https://github.com/Ayush001verma/zomato-order-service/actions/workflows/ci.yml/badge.svg)

# Zomato Order Service

A Go HTTP service for creating and managing food orders. It stores orders in PostgreSQL, uses Redis for order-read caching and request rate limiting, and publishes order and payment events through Kafka.

## Architecture

```text
HTTP client
    │
    ▼
order-service ── PostgreSQL (orders, payments, restaurant_orders)
    │                    ▲
    ├── Redis             │
    └── Kafka             │
         ├── order.placed ── payment-consumer
         ├── order.status_changed
         └── payment.completed
```

Kafka topics are created by the `kafka-init` Compose service. Order creation and status changes write `order.placed` and `order.status_changed` events to the outbox in the same transaction as the order change. The payment consumer handles each `order.placed` order once using the unique `payments.order_id` constraint, then records its `payment.completed` event in the outbox. The outbox relay publishes pending events to Kafka with retries. The restaurant orders table is prepared by migration `004`; a restaurant consumer is not included yet.


## Requirements

- Docker Desktop with Docker Compose
- Go 1.27.4 or newer
- `curl.exe` for the PowerShell examples

## Start the services

From the project directory:

```powershell
docker compose up -d --build
docker compose ps -a
```

The Compose stack runs PostgreSQL, Redis, Kafka, the Kafka topic initializer, and the order service. On first startup with an empty PostgreSQL volume, the SQL files in `migrations/` run automatically. PostgreSQL only runs those initialization scripts when its data directory is first created. For an existing database, apply a newly added migration explicitly, for example:

```powershell
Get-Content -Raw migrations\004_restaurant_orders.sql | docker compose exec -T postgres psql -U zomato -d orders_db
```

Check the service health endpoint:

```powershell
curl.exe http://localhost:8080/health
```

Expected response:

```json
{"db":"up","status":"ok"}
```

## HTTP API

### Create an order

`POST /orders` accepts `customer_id`, `restaurant_id`, and an `items` array. Each item has an `item_id`, `name`, `quantity`, and `unit_price_paise`. The service calculates the total; clients must not send a total or status. The `Idempotency-Key` header is optional. Reusing a key returns the existing order instead of creating another one.

The sample request in `order1.json` creates an order totalling 68,000 paise (₹680.00):

```powershell
curl.exe -i -X POST http://localhost:8080/orders `
  -H "Content-Type: application/json" `
  -H "Idempotency-Key: order-demo-1" `
  --data-binary "@order1.json"
```

The API responds with `201 Created` and the order, including its generated `id`.

### Get an order

```powershell
curl.exe http://localhost:8080/orders/ORDER_ID
```

### Update order status

```powershell
curl.exe -i -X PATCH http://localhost:8080/orders/ORDER_ID/status `
  -H "Content-Type: application/json" `
  -d "{`"status`":`"CONFIRMED`"}"
```

Allowed transitions are:

```text
PLACED    → CONFIRMED or CANCELLED
CONFIRMED → PREPARING or CANCELLED
PREPARING → PICKED_UP or CANCELLED
PICKED_UP → DELIVERED
```

Invalid input returns `400 Bad Request`, an unknown order returns `404 Not Found`, and an invalid status transition returns `409 Conflict`. Order creation is rate limited to 10 requests per minute per client IP. The rate limiter fails open if Redis is unavailable.

## Run the payment consumer

With the Compose services running, open another PowerShell terminal in the project directory:

```powershell
go run ./cmd/payment-consumer
```

It reads `order.placed` in the `payment-service` consumer group, records a payment once per order, and publishes a `payment.completed` event for each new payment. Press `Ctrl+C` to stop it.

To inspect retained payment events from the beginning of the topic:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh `
  --bootstrap-server kafka:9094 `
  --topic payment.completed `
  --from-beginning `
  --timeout-ms 10000
```

The console consumer has no group by default, so it reads independently and does not change the `payment-service` group offsets. It exits after the configured period without messages; a timeout after printing events is expected.

For a basic reader of `order.placed`, run `go run ./cmd/order-consumer`. It uses the `debug-consumer` group by default; set `GROUP_ID` to choose a different group.

## Build

```powershell
go build ./...
```

## Configuration

The services have defaults for local development. The Compose configuration overrides them with container-network addresses.

| Variable | Default | Used by |
| --- | --- | --- |
| `DATABASE_URL` | `postgres://zomato:zomato123@localhost:5432/orders_db?sslmode=disable` | Order service and payment consumer |
| `REDIS_ADDR` | `localhost:6379` | Order service |
| `KAFKA_BROKERS` | `localhost:9092` | Order service and consumers |
| `GROUP_ID` | `debug-consumer` | Order consumer |
| `CRASH_BEFORE_COMMIT` | `false` | Payment consumer demo; when `true`, exits after handling a message but before committing its offset |

Within Compose, the broker address is `kafka:9094`; from the host, it is `localhost:9092`.

## Stop the services

```powershell
docker compose down
```

This stops and removes the containers and network while preserving the PostgreSQL data volume. Do not add `-v` if you want to keep that data.
