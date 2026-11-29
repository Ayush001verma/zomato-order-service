CREATE TABLE IF NOT EXISTS payments (
    id           BIGSERIAL PRIMARY KEY,
    order_id     UUID        NOT NULL UNIQUE,
    amount_paise BIGINT      NOT NULL CHECK (amount_paise > 0),
    status       TEXT        NOT NULL DEFAULT 'SUCCESS',
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
