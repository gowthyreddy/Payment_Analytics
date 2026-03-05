-- Connect: docker exec -it clickhouse clickhouse-client


-- Current MRR by currency
SELECT
    currency,
    round(mrr, 2) as current_mrr,
    active_subscriptions,
    snapshot_timestamp as as_of
FROM billing_analytics.mrr_snapshots
ORDER BY currency, snapshot_timestamp DESC
LIMIT 1 BY currency;

-- Total MRR across all currencies
SELECT
    round(sum(mrr), 2) as total_mrr,
    sum(active_subscriptions) as total_active
FROM (
    SELECT currency, argMax(mrr, snapshot_timestamp) as mrr,
           argMax(active_subscriptions, snapshot_timestamp) as active_subscriptions
    FROM billing_analytics.mrr_snapshots
    GROUP BY currency
);


-- Daily MRR trend (last 30 days)
SELECT
    toDate(snapshot_timestamp) as date,
    currency,
    round(argMax(mrr, snapshot_timestamp), 2) as mrr,
    argMax(active_subscriptions, snapshot_timestamp) as active_subs
FROM billing_analytics.mrr_snapshots
WHERE snapshot_timestamp >= now() - INTERVAL 30 DAY
GROUP BY date, currency
ORDER BY date, currency;

-- Day-over-day MRR growth
WITH daily_mrr AS (
    SELECT
        toDate(snapshot_timestamp) as date,
        currency,
        argMax(mrr, snapshot_timestamp) as mrr
    FROM billing_analytics.mrr_snapshots
    GROUP BY date, currency
)
SELECT
    date,
    currency,
    round(mrr, 2) as mrr,
    round(mrr - lagInFrame(mrr) OVER (PARTITION BY currency ORDER BY date), 2) as mrr_change,
    round((mrr - lagInFrame(mrr) OVER (PARTITION BY currency ORDER BY date)) /
          lagInFrame(mrr) OVER (PARTITION BY currency ORDER BY date) * 100, 2) as growth_pct
FROM daily_mrr
ORDER BY currency, date;


-- Active subscriptions by plan
SELECT
    plan_name,
    count() as subscription_count,
    round(sum(monthly_price), 2) as mrr_contribution,
    round(avg(monthly_price), 2) as avg_price
FROM billing_analytics.subscription_state FINAL
WHERE status = 'active'
GROUP BY plan_name
ORDER BY mrr_contribution DESC;

-- Subscription distribution by currency
SELECT
    currency,
    status,
    count() as count,
    round(sum(monthly_price), 2) as total_mrr
FROM billing_analytics.subscription_state FINAL
GROUP BY currency, status
ORDER BY currency, status;


-- Churn over time
SELECT
    toDate(event_timestamp) as date,
    count() as cancellations,
    round(sum(price), 2) as churned_mrr
FROM billing_analytics.subscription_events
WHERE event_type = 'subscription_canceled'
GROUP BY date
ORDER BY date;

-- Churn by plan
SELECT
    plan_name,
    count() as cancellations,
    round(sum(price), 2) as churned_mrr
FROM billing_analytics.subscription_events
WHERE event_type = 'subscription_canceled'
GROUP BY plan_name
ORDER BY cancellations DESC;

-- Cancellation reasons
SELECT
    cancellation_reason,
    count() as count,
    round(count() * 100.0 / sum(count()) OVER (), 2) as percentage
FROM billing_analytics.subscription_events
WHERE event_type = 'subscription_canceled'
  AND cancellation_reason IS NOT NULL
GROUP BY cancellation_reason
ORDER BY count DESC;


-- New vs churned by day
SELECT
    toDate(event_timestamp) as date,
    countIf(event_type = 'subscription_created') as new_subscriptions,
    countIf(event_type = 'subscription_canceled') as canceled_subscriptions,
    countIf(event_type = 'subscription_created') - countIf(event_type = 'subscription_canceled') as net_change
FROM billing_analytics.subscription_events
WHERE event_type IN ('subscription_created', 'subscription_canceled')
GROUP BY date
ORDER BY date;

-- Upgrade/downgrade activity
SELECT
    toDate(event_timestamp) as date,
    countIf(event_type = 'subscription_upgraded') as upgrades,
    countIf(event_type = 'subscription_downgraded') as downgrades,
    round(sumIf(price - previous_price, event_type = 'subscription_upgraded'), 2) as upgrade_mrr_gain,
    round(sumIf(price - previous_price, event_type = 'subscription_downgraded'), 2) as downgrade_mrr_loss
FROM billing_analytics.subscription_events
WHERE event_type IN ('subscription_upgraded', 'subscription_downgraded')
GROUP BY date
ORDER BY date;


-- Monthly cohorts
SELECT
    toStartOfMonth(event_timestamp) as cohort_month,
    count() as new_subscriptions,
    round(sum(price), 2) as initial_mrr
FROM billing_analytics.subscription_events
WHERE event_type = 'subscription_created'
GROUP BY cohort_month
ORDER BY cohort_month;


-- Latest snapshot per currency (dashboard)
SELECT
    currency,
    mrr,
    mrr_delta,
    active_subscriptions,
    trigger_event_type as last_event,
    snapshot_timestamp,
    processed_at,
    dateDiff('second', snapshot_timestamp, now()) as seconds_ago
FROM billing_analytics.mrr_snapshots
ORDER BY snapshot_timestamp DESC
LIMIT 1 BY currency;

-- Event throughput (last hour)
SELECT
    toStartOfMinute(event_timestamp) as minute,
    count() as events,
    uniq(subscription_id) as unique_subscriptions
FROM billing_analytics.subscription_events
WHERE event_timestamp >= now() - INTERVAL 1 HOUR
GROUP BY minute
ORDER BY minute;


-- Event counts by type
SELECT
    event_type,
    count() as count,
    min(event_timestamp) as first_event,
    max(event_timestamp) as last_event
FROM billing_analytics.subscription_events
GROUP BY event_type
ORDER BY count DESC;

-- Events per day (check for gaps)
SELECT
    toDate(event_timestamp) as date,
    count() as events
FROM billing_analytics.subscription_events
GROUP BY date
ORDER BY date;
