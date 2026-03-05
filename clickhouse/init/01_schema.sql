CREATE DATABASE IF NOT EXISTS billing_analytics;

CREATE TABLE IF NOT EXISTS billing_analytics.subscription_events
(
    event_id String,
    event_type LowCardinality(String),
    event_timestamp DateTime64(3),
    subscription_id String,
    customer_id String,
    plan_id LowCardinality(String),
    plan_name LowCardinality(String),
    price Decimal64(2),
    currency LowCardinality(String),
    billing_period LowCardinality(String),
    effective_date DateTime64(3),
    previous_plan_id Nullable(String),
    previous_price Nullable(Decimal64(2)),
    cancellation_reason Nullable(String),
    payment_amount Nullable(Decimal64(2)),
    payment_status Nullable(String),
    trial_end Nullable(DateTime64(3)),
    metadata String DEFAULT '{}',
    inserted_at DateTime64(3) DEFAULT now64(3)
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(event_timestamp)
ORDER BY (currency, event_timestamp, subscription_id)
TTL toDateTime(event_timestamp) + INTERVAL 2 YEAR
SETTINGS index_granularity = 8192;


CREATE TABLE IF NOT EXISTS billing_analytics.mrr_snapshots
(
    snapshot_timestamp DateTime64(3),
    currency LowCardinality(String),
    mrr Decimal64(2),
    mrr_delta Decimal64(2),
    active_subscriptions UInt32,
    trigger_event_type LowCardinality(String),
    trigger_subscription_id String,
    total_created UInt32,
    total_canceled UInt32,
    total_upgrades UInt32,
    total_downgrades UInt32,
    processed_at DateTime64(3) DEFAULT now64(3)
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(snapshot_timestamp)
ORDER BY (currency, snapshot_timestamp)
TTL toDateTime(snapshot_timestamp) + INTERVAL 2 YEAR
SETTINGS index_granularity = 8192;


CREATE TABLE IF NOT EXISTS billing_analytics.mrr_daily
(
    date Date,
    currency LowCardinality(String),
    mrr_end_of_day Decimal64(2),
    active_subscriptions UInt32,
    new_subscriptions UInt32,
    canceled_subscriptions UInt32,
    upgrades UInt32,
    downgrades UInt32,
    gross_mrr_change Decimal64(2),
    net_mrr_change Decimal64(2)
)
ENGINE = SummingMergeTree()
PARTITION BY toYYYYMM(date)
ORDER BY (currency, date);


-- ReplacingMergeTree deduplicates by subscription_id, keeping the row with the latest updated_at
CREATE TABLE IF NOT EXISTS billing_analytics.subscription_state
(
    subscription_id String,
    customer_id String,
    plan_id LowCardinality(String),
    plan_name LowCardinality(String),
    price Decimal64(2),
    monthly_price Decimal64(2),
    currency LowCardinality(String),
    billing_period LowCardinality(String),
    status LowCardinality(String),
    created_at DateTime64(3),
    updated_at DateTime64(3),
    canceled_at Nullable(DateTime64(3)),
    cancellation_reason Nullable(String)
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY subscription_id
SETTINGS index_granularity = 8192;


CREATE TABLE IF NOT EXISTS billing_analytics.dim_customers
(
    customer_id String,
    first_seen_at DateTime64(3),
    last_seen_at DateTime64(3),
    total_subscriptions UInt32,
    lifetime_value Decimal64(2),
    current_mrr Decimal64(2),
    status LowCardinality(String)
)
ENGINE = ReplacingMergeTree(last_seen_at)
ORDER BY customer_id
SETTINGS index_granularity = 8192;


CREATE TABLE IF NOT EXISTS billing_analytics.dim_plans
(
    plan_id String,
    plan_name String,
    base_price Decimal64(2),
    tier LowCardinality(String)
)
ENGINE = ReplacingMergeTree()
ORDER BY plan_id
SETTINGS index_granularity = 8192;


CREATE VIEW IF NOT EXISTS billing_analytics.v_current_mrr AS
SELECT
    currency,
    argMax(mrr, snapshot_timestamp) AS current_mrr,
    argMax(active_subscriptions, snapshot_timestamp) AS active_subscriptions,
    max(snapshot_timestamp) AS as_of
FROM billing_analytics.mrr_snapshots
GROUP BY currency;

CREATE VIEW IF NOT EXISTS billing_analytics.v_mrr_trend AS
SELECT
    toDate(snapshot_timestamp) AS date,
    currency,
    argMax(mrr, snapshot_timestamp) AS mrr,
    argMax(active_subscriptions, snapshot_timestamp) AS active_subscriptions
FROM billing_analytics.mrr_snapshots
WHERE snapshot_timestamp >= now() - INTERVAL 30 DAY
GROUP BY date, currency
ORDER BY date, currency;

CREATE VIEW IF NOT EXISTS billing_analytics.v_subscriptions_by_plan AS
SELECT
    plan_name,
    currency,
    count() as active_count,
    sum(monthly_price) as total_mrr
FROM billing_analytics.subscription_state
WHERE status = 'active'
GROUP BY plan_name, currency
ORDER BY total_mrr DESC;

CREATE VIEW IF NOT EXISTS billing_analytics.v_customer_retention AS
SELECT
    c.customer_id,
    c.status as customer_status,
    c.current_mrr,
    c.lifetime_value,
    count(s.subscription_id) as active_subscriptions,
    min(s.created_at) as first_subscription,
    max(s.updated_at) as last_activity
FROM billing_analytics.dim_customers c
LEFT JOIN billing_analytics.subscription_state s
    ON c.customer_id = s.customer_id AND s.status = 'active'
GROUP BY c.customer_id, c.status, c.current_mrr, c.lifetime_value;
