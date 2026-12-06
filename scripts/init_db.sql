-- scripts/init_db.sql — exécuté au premier démarrage sur la base "churn"

CREATE TABLE IF NOT EXISTS customers (
    customer_id        BIGINT PRIMARY KEY,
    email_hash         TEXT,
    tenure_months      INT,
    signup_date        DATE,
    preferred_device   TEXT,
    satisfaction_score FLOAT,
    warehouse_to_home  INT,
    preferred_payment  TEXT
);

CREATE TABLE IF NOT EXISTS orders (
    order_id      BIGINT PRIMARY KEY,
    customer_id   BIGINT REFERENCES customers(customer_id),
    order_date    TIMESTAMP,
    amount        FLOAT,
    cashback      FLOAT,
    n_items       INT,
    n_complaints  INT,
    status        TEXT
);

CREATE TABLE IF NOT EXISTS churn_labels (
    customer_id BIGINT PRIMARY KEY REFERENCES customers(customer_id),
    churn_30d   INT
);

CREATE TABLE IF NOT EXISTS campaign_log (
    campaign_id     SERIAL PRIMARY KEY,
    customer_id     BIGINT REFERENCES customers(customer_id),
    sent_date       TIMESTAMP,
    treatment       INT,
    discount_pct    FLOAT,
    channel         TEXT,
    churn_30d_after INT
);

CREATE INDEX IF NOT EXISTS idx_orders_customer   ON orders(customer_id);
CREATE INDEX IF NOT EXISTS idx_orders_date       ON orders(order_date);
CREATE INDEX IF NOT EXISTS idx_campaign_customer ON campaign_log(customer_id);