CREATE TABLE IF NOT EXISTS restaurant_orders (
    id          BIGSERIAL PRIMARY KEY,
    order_id    UUID        NOT NULL UNIQUE,
    status      TEXT        NOT NULL DEFAULT 'ACCEPTED',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
