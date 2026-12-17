BEGIN;

-- Apply before starting the sale. Do not hold up an active writer while
-- waiting for the lock needed to build the index.
SET LOCAL lock_timeout = '5s';

CREATE INDEX IF NOT EXISTS raw_events_fashion_funnel
    ON shopper.raw_events (feed_id, event_time)
    WHERE category = 'Fashion' AND event_type IN ('add_to_cart', 'purchase');

CREATE TABLE IF NOT EXISTS shopper.fashion_conversion_status (
    feed_id text PRIMARY KEY,
    checked_at timestamptz NOT NULL,
    status text NOT NULL CHECK (status IN ('paused', 'insufficient', 'watching', 'drop', 'recovered')),
    current_carts bigint CHECK (current_carts >= 0),
    current_purchases bigint CHECK (current_purchases >= 0),
    baseline_carts bigint CHECK (baseline_carts >= 0),
    baseline_purchases bigint CHECK (baseline_purchases >= 0),
    CHECK (
        (status = 'paused' AND num_nonnulls(current_carts, current_purchases, baseline_carts, baseline_purchases) = 0)
        OR (status <> 'paused' AND num_nonnulls(current_carts, current_purchases, baseline_carts, baseline_purchases) = 4)
    )
);

COMMIT;
