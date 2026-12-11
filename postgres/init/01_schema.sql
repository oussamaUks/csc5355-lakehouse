-- =====================================================================
-- CSC5355 Lakehouse – OLTP source schema ("AtlasShop" e-commerce)
-- Runs automatically on first start of the primary (docker-entrypoint-initdb.d)
-- =====================================================================

CREATE SCHEMA IF NOT EXISTS shop;
SET search_path TO shop, public;

-- ---------------------------------------------------------------------
-- Dimension-like tables (small, frequently updated)
-- ---------------------------------------------------------------------
CREATE TABLE customers (
    customer_id   BIGSERIAL PRIMARY KEY,
    first_name    VARCHAR(60)  NOT NULL,
    last_name     VARCHAR(60)  NOT NULL,
    email         VARCHAR(120) NOT NULL UNIQUE,
    city          VARCHAR(60)  NOT NULL,
    region        VARCHAR(60)  NOT NULL,
    segment       VARCHAR(20)  NOT NULL DEFAULT 'regular'
                  CHECK (segment IN ('regular', 'premium', 'vip')),
    created_at    TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE TABLE products (
    product_id    BIGSERIAL PRIMARY KEY,
    sku           VARCHAR(20)   NOT NULL UNIQUE,
    name          VARCHAR(120)  NOT NULL,
    category      VARCHAR(40)   NOT NULL,
    price         NUMERIC(10,2) NOT NULL CHECK (price >= 0),
    stock         INTEGER       NOT NULL DEFAULT 0 CHECK (stock >= 0),
    created_at    TIMESTAMPTZ   NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ   NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------
-- Fact-like tables (high volume) – RANGE partitioned by month.
-- In PostgreSQL the partition key must be part of every unique key,
-- so the PK is (order_id, order_ts).
-- ---------------------------------------------------------------------
CREATE TABLE orders (
    order_id      BIGSERIAL,
    customer_id   BIGINT        NOT NULL REFERENCES customers(customer_id),
    order_ts      TIMESTAMPTZ   NOT NULL DEFAULT now(),
    status        VARCHAR(20)   NOT NULL DEFAULT 'pending'
                  CHECK (status IN ('pending','paid','shipped','delivered','cancelled')),
    channel       VARCHAR(20)   NOT NULL DEFAULT 'web'
                  CHECK (channel IN ('web','mobile','store')),
    total_amount  NUMERIC(12,2) NOT NULL DEFAULT 0,
    updated_at    TIMESTAMPTZ   NOT NULL DEFAULT now(),
    PRIMARY KEY (order_id, order_ts)
) PARTITION BY RANGE (order_ts);

CREATE TABLE order_items (
    order_item_id BIGSERIAL,
    order_id      BIGINT        NOT NULL,
    order_ts      TIMESTAMPTZ   NOT NULL,
    product_id    BIGINT        NOT NULL REFERENCES products(product_id),
    quantity      INTEGER       NOT NULL CHECK (quantity > 0),
    unit_price    NUMERIC(10,2) NOT NULL,
    PRIMARY KEY (order_item_id, order_ts),
    FOREIGN KEY (order_id, order_ts) REFERENCES orders(order_id, order_ts) ON DELETE CASCADE
) PARTITION BY RANGE (order_ts);

CREATE TABLE payments (
    payment_id    BIGSERIAL PRIMARY KEY,
    order_id      BIGINT        NOT NULL,
    order_ts      TIMESTAMPTZ   NOT NULL,
    method        VARCHAR(20)   NOT NULL CHECK (method IN ('card','cash_on_delivery','wallet','bank_transfer')),
    amount        NUMERIC(12,2) NOT NULL,
    status        VARCHAR(20)   NOT NULL DEFAULT 'authorized'
                  CHECK (status IN ('authorized','captured','refunded','failed')),
    paid_at       TIMESTAMPTZ   NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ   NOT NULL DEFAULT now(),
    FOREIGN KEY (order_id, order_ts) REFERENCES orders(order_id, order_ts) ON DELETE CASCADE
);

-- Monthly partitions 2025-01 .. 2027-12 + a DEFAULT catch-all partition
DO $$
DECLARE
    m DATE := DATE '2025-01-01';
BEGIN
    WHILE m < DATE '2028-01-01' LOOP
        EXECUTE format(
            'CREATE TABLE orders_%s PARTITION OF orders FOR VALUES FROM (%L) TO (%L)',
            to_char(m, 'YYYY_MM'), m, (m + INTERVAL '1 month')::date);
        EXECUTE format(
            'CREATE TABLE order_items_%s PARTITION OF order_items FOR VALUES FROM (%L) TO (%L)',
            to_char(m, 'YYYY_MM'), m, (m + INTERVAL '1 month')::date);
        m := (m + INTERVAL '1 month')::date;
    END LOOP;
END $$;
CREATE TABLE orders_default      PARTITION OF orders      DEFAULT;
CREATE TABLE order_items_default PARTITION OF order_items DEFAULT;

-- Secondary indexes (propagate to all partitions)
CREATE INDEX idx_orders_customer      ON orders (customer_id);
CREATE INDEX idx_orders_status        ON orders (status);
CREATE INDEX idx_order_items_order    ON order_items (order_id, order_ts);
CREATE INDEX idx_payments_order       ON payments (order_id, order_ts);

-- ---------------------------------------------------------------------
-- Keep updated_at honest (CDC consumers use it for ordering/debugging)
-- ---------------------------------------------------------------------
CREATE OR REPLACE FUNCTION touch_updated_at() RETURNS trigger AS $$
BEGIN
    NEW.updated_at := now();
    RETURN NEW;
END $$ LANGUAGE plpgsql;

CREATE TRIGGER trg_customers_touch BEFORE UPDATE ON customers FOR EACH ROW EXECUTE FUNCTION touch_updated_at();
CREATE TRIGGER trg_products_touch  BEFORE UPDATE ON products  FOR EACH ROW EXECUTE FUNCTION touch_updated_at();
CREATE TRIGGER trg_orders_touch    BEFORE UPDATE ON orders    FOR EACH ROW EXECUTE FUNCTION touch_updated_at();
CREATE TRIGGER trg_payments_touch  BEFORE UPDATE ON payments  FOR EACH ROW EXECUTE FUNCTION touch_updated_at();
