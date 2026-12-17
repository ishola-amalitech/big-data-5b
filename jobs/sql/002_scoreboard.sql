BEGIN;

-- Serialize the initial backfill with live inserts. Future writes queue new
-- events in the same transaction that makes them visible to raw queries.
LOCK TABLE shopper.raw_events IN SHARE ROW EXCLUSIVE MODE;

CREATE TABLE IF NOT EXISTS shopper.scoreboard_outbox (
    sequence_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    feed_id text NOT NULL,
    event_id text NOT NULL,
    UNIQUE (feed_id, event_id),
    FOREIGN KEY (feed_id, event_id) REFERENCES shopper.raw_events (feed_id, event_id)
);

CREATE INDEX IF NOT EXISTS scoreboard_outbox_feed_sequence
    ON shopper.scoreboard_outbox (feed_id, sequence_id);

ALTER TABLE shopper.scoreboard_outbox ADD COLUMN IF NOT EXISTS admitted_at timestamptz;
UPDATE shopper.scoreboard_outbox AS q
SET admitted_at = r.batch_started_at
FROM shopper.raw_events AS r
WHERE (q.feed_id, q.event_id) = (r.feed_id, r.event_id) AND q.admitted_at IS NULL;
ALTER TABLE shopper.scoreboard_outbox ALTER COLUMN admitted_at SET DEFAULT clock_timestamp();
ALTER TABLE shopper.scoreboard_outbox ALTER COLUMN admitted_at SET NOT NULL;

CREATE OR REPLACE FUNCTION shopper.queue_scoreboard_event() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO shopper.scoreboard_outbox (feed_id, event_id)
    VALUES (NEW.feed_id, NEW.event_id);
    RETURN NEW;
END;
$$;

CREATE OR REPLACE TRIGGER queue_scoreboard_event
AFTER INSERT ON shopper.raw_events
FOR EACH ROW EXECUTE FUNCTION shopper.queue_scoreboard_event();

WITH missing AS (
    SELECT r.feed_id, r.event_id, r.batch_started_at, r.source_file, r.source_line
    FROM shopper.raw_events AS r
    WHERE NOT EXISTS (
        SELECT 1 FROM shopper.scoreboard_outbox AS q
        WHERE (q.feed_id, q.event_id) = (r.feed_id, r.event_id)
    )
)
INSERT INTO shopper.scoreboard_outbox (feed_id, event_id, admitted_at)
SELECT feed_id, event_id, batch_started_at
FROM missing
ORDER BY feed_id, batch_started_at, source_file, source_line
ON CONFLICT (feed_id, event_id) DO NOTHING;

CREATE OR REPLACE VIEW shopper.scoreboard_input AS
SELECT
    q.sequence_id, q.feed_id, r.event_id, r.event_time, r.event_day, r.category,
    r.event_type, q.admitted_at,
    CASE
        WHEN r.event_time > q.admitted_at THEN 'future_event_time'
        WHEN q.admitted_at >= (
            (r.event_day + 1)::timestamp AT TIME ZONE 'UTC'
        ) + interval '12 hours' THEN 'closed_reporting_day'
    END AS exclusion_reason
FROM shopper.scoreboard_outbox AS q
-- One outbox row references one raw event. Use its composite primary key
-- so a feed-scoped query cannot pick a join that rescans the whole feed.
JOIN LATERAL (
    SELECT event_id, event_time, event_day, category, event_type
    FROM shopper.raw_events
    WHERE (feed_id, event_id) = (q.feed_id, q.event_id)
    LIMIT 1
) AS r ON true;

CREATE OR REPLACE VIEW shopper.scoreboard_reconciliation AS
SELECT feed_id, event_id, event_time, event_day, category, event_type, admitted_at, exclusion_reason
FROM shopper.scoreboard_input
WHERE exclusion_reason IS NOT NULL;

CREATE TABLE IF NOT EXISTS shopper.scoreboard_generations (
    feed_id text NOT NULL,
    generation text NOT NULL,
    checkpoint_id uuid NOT NULL,
    PRIMARY KEY (feed_id, generation)
);

CREATE TABLE IF NOT EXISTS shopper.category_scoreboard (
    feed_id text NOT NULL,
    generation text NOT NULL,
    event_day date NOT NULL,
    category text NOT NULL,
    views bigint NOT NULL CHECK (views >= 0),
    cart_additions bigint NOT NULL CHECK (cart_additions >= 0),
    purchases bigint NOT NULL CHECK (purchases >= 0),
    last_batch_id bigint NOT NULL,
    published_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    PRIMARY KEY (feed_id, generation, event_day, category)
);

COMMIT;
