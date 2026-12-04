CREATE TABLE payments (
    id           UUID PRIMARY KEY,
    -- One payment per order. The UNIQUE constraint is the last line of defence against double charging,
    -- even if two consumers process the same event at the same time (for example during a rebalance).
    order_id     UUID           NOT NULL UNIQUE,
    customer_id  VARCHAR(64)    NOT NULL,
    amount       NUMERIC(12, 2) NOT NULL,
    status       VARCHAR(16)    NOT NULL,
    created_at   TIMESTAMPTZ    NOT NULL
);
