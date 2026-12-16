BEGIN;

CREATE SCHEMA IF NOT EXISTS shopper;

-- A feed identifier stays the same across retries and re-uploads. The simulator
-- can regenerate IDs in a different run, so isolate independent experiments.
CREATE TABLE IF NOT EXISTS shopper.event_identity (
    feed_id text NOT NULL,
    event_id text NOT NULL,
    base_payload text[] NOT NULL CHECK (cardinality(base_payload) = 12),
    PRIMARY KEY (feed_id, event_id)
);

CREATE TABLE IF NOT EXISTS shopper.raw_events (
    feed_id text NOT NULL,
    event_id text NOT NULL,
    source_file text NOT NULL,
    source_line integer NOT NULL CHECK (source_line > 0),
    event_time timestamptz NOT NULL,
    event_day date NOT NULL CHECK (event_day = (event_time AT TIME ZONE 'UTC')::date),
    event_type text NOT NULL CHECK (event_type IN ('view', 'add_to_cart', 'purchase')),
    product_id text NOT NULL,
    category text NOT NULL,
    quantity integer NOT NULL CHECK (quantity > 0),
    unit_price_ghs numeric(14,2) NOT NULL CHECK (unit_price_ghs >= 0),
    session_id text,
    customer_id text,
    device text,
    city text,
    batch_started_at timestamptz NOT NULL DEFAULT transaction_timestamp(),
    PRIMARY KEY (feed_id, event_id),
    FOREIGN KEY (feed_id, event_id) REFERENCES shopper.event_identity (feed_id, event_id)
);

-- One row per physical source record, including rejected and repeated rows.
-- A renamed replay gets new receipts while retries of the same file do not.
CREATE TABLE IF NOT EXISTS shopper.event_receipts (
    feed_id text NOT NULL,
    source_file text NOT NULL,
    source_line integer NOT NULL CHECK (source_line > 0),
    event_id text,
    raw_record text NOT NULL,
    outcome text NOT NULL CHECK (outcome IN ('accepted', 'repeat', 'quarantined')),
    quarantine_reason text,
    batch_started_at timestamptz NOT NULL DEFAULT transaction_timestamp(),
    CHECK ((outcome = 'quarantined') = (quarantine_reason IS NOT NULL)),
    PRIMARY KEY (feed_id, source_file, source_line)
);

CREATE OR REPLACE VIEW shopper.quarantine AS
SELECT feed_id, source_file, source_line, event_id, raw_record, quarantine_reason, batch_started_at
FROM shopper.event_receipts
WHERE outcome = 'quarantined';

COMMIT;
