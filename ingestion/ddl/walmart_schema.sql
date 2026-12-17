-- =====================================================================
-- Sistema origen (OLTP) de Walmart en Neon
-- =====================================================================

CREATE TABLE IF NOT EXISTS customers (
    customer_id       BIGINT        PRIMARY KEY,
    first_name        VARCHAR(100),
    last_name         VARCHAR(100),
    email             VARCHAR(255),
    phone             VARCHAR(50),
    city              VARCHAR(100),
    province          VARCHAR(100),
    country           VARCHAR(100),
    created_timestamp TIMESTAMP     NOT NULL,
    updated_timestamp TIMESTAMP     NOT NULL,
    is_active         CHAR(1)       NOT NULL DEFAULT 'Y',
    CONSTRAINT ck_customers_is_active CHECK (is_active IN ('Y', 'N'))
);

CREATE TABLE IF NOT EXISTS stores (
    store_id          BIGINT        PRIMARY KEY,
    store_name        VARCHAR(255)  NOT NULL,
    city              VARCHAR(100),
    province          VARCHAR(100),
    country           VARCHAR(100),
    created_timestamp TIMESTAMP     NOT NULL,
    updated_timestamp TIMESTAMP     NOT NULL,
    is_active         CHAR(1)       NOT NULL DEFAULT 'Y',
    CONSTRAINT ck_stores_is_active CHECK (is_active IN ('Y', 'N'))
);

CREATE TABLE IF NOT EXISTS products (
    product_id        BIGINT         PRIMARY KEY,
    product_name      VARCHAR(255)   NOT NULL,
    category          VARCHAR(100),
    brand             VARCHAR(100),
    price             NUMERIC(10, 2) NOT NULL,
    created_timestamp TIMESTAMP      NOT NULL,
    updated_timestamp TIMESTAMP      NOT NULL,
    is_active         CHAR(1)        NOT NULL DEFAULT 'Y',
    CONSTRAINT ck_products_is_active CHECK (is_active IN ('Y', 'N')),
    CONSTRAINT ck_products_price     CHECK (price >= 0)
);

CREATE TABLE IF NOT EXISTS employees (
    employee_id       BIGINT         PRIMARY KEY,
    store_id          BIGINT         NOT NULL REFERENCES stores (store_id),
    first_name        VARCHAR(100),
    last_name         VARCHAR(100),
    email             VARCHAR(255),
    job_title         VARCHAR(100),
    salary            NUMERIC(10, 2),
    created_timestamp TIMESTAMP      NOT NULL,
    updated_timestamp TIMESTAMP      NOT NULL,
    is_active         CHAR(1)        NOT NULL DEFAULT 'Y',
    CONSTRAINT ck_employees_is_active CHECK (is_active IN ('Y', 'N')),
    CONSTRAINT ck_employees_salary    CHECK (salary >= 0)
);

CREATE TABLE IF NOT EXISTS orders (
    order_id          BIGINT         PRIMARY KEY,
    customer_id       BIGINT         NOT NULL REFERENCES customers (customer_id),
    store_id          BIGINT         NOT NULL REFERENCES stores (store_id),
    order_timestamp   TIMESTAMP      NOT NULL,
    payment_method    VARCHAR(50),
    order_status      VARCHAR(50),
    total_amount      NUMERIC(12, 2) NOT NULL,
    created_timestamp TIMESTAMP      NOT NULL,
    updated_timestamp TIMESTAMP      NOT NULL,
    is_active         CHAR(1)        NOT NULL DEFAULT 'Y',
    CONSTRAINT ck_orders_is_active    CHECK (is_active IN ('Y', 'N')),
    CONSTRAINT ck_orders_total_amount CHECK (total_amount >= 0)
);

CREATE TABLE IF NOT EXISTS order_items (
    order_item_id     BIGINT         PRIMARY KEY,
    order_id          BIGINT         NOT NULL REFERENCES orders (order_id),
    product_id        BIGINT         NOT NULL REFERENCES products (product_id),
    quantity          INT            NOT NULL,
    unit_price        NUMERIC(10, 2) NOT NULL,
    line_amount       NUMERIC(12, 2) NOT NULL,
    created_timestamp TIMESTAMP      NOT NULL,
    updated_timestamp TIMESTAMP      NOT NULL,
    is_active         CHAR(1)        NOT NULL DEFAULT 'Y',
    CONSTRAINT ck_order_items_is_active  CHECK (is_active IN ('Y', 'N')),
    CONSTRAINT ck_order_items_quantity   CHECK (quantity > 0),
    CONSTRAINT ck_order_items_unit_price CHECK (unit_price >= 0)
);

-- ---------------------------------------------------------------------
-- Índices
-- updated_timestamp: filtro de la ingesta incremental
--   (WHERE updated_timestamp > :ultima_carga).
-- FK: Postgres no indexa las claves foráneas automáticamente; estos
--   índices aceleran los JOIN y las validaciones de integridad.
-- ---------------------------------------------------------------------
CREATE INDEX IF NOT EXISTS ix_customers_updated_ts   ON customers   (updated_timestamp);
CREATE INDEX IF NOT EXISTS ix_stores_updated_ts      ON stores      (updated_timestamp);
CREATE INDEX IF NOT EXISTS ix_products_updated_ts    ON products    (updated_timestamp);
CREATE INDEX IF NOT EXISTS ix_employees_updated_ts   ON employees   (updated_timestamp);
CREATE INDEX IF NOT EXISTS ix_orders_updated_ts      ON orders      (updated_timestamp);
CREATE INDEX IF NOT EXISTS ix_order_items_updated_ts ON order_items (updated_timestamp);

CREATE INDEX IF NOT EXISTS ix_employees_store_id     ON employees   (store_id);
CREATE INDEX IF NOT EXISTS ix_orders_customer_id     ON orders      (customer_id);
CREATE INDEX IF NOT EXISTS ix_orders_store_id        ON orders      (store_id);
CREATE INDEX IF NOT EXISTS ix_order_items_order_id   ON order_items (order_id);
CREATE INDEX IF NOT EXISTS ix_order_items_product_id ON order_items (product_id);
