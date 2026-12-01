CREATE TABLE orders (
    id            UUID PRIMARY KEY,
    customer_id   VARCHAR(64)    NOT NULL,
    product_id    VARCHAR(64)    NOT NULL,
    quantity      INT            NOT NULL CHECK (quantity > 0),
    total_amount  NUMERIC(12, 2) NOT NULL,
    status        VARCHAR(16)    NOT NULL,
    created_at    TIMESTAMPTZ    NOT NULL
);
