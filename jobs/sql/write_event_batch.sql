-- Fix identity in source order within this transaction. An otherwise invalid
-- row can still establish a reference if its original fields and ID are intact.
INSERT INTO shopper.event_identity (feed_id, event_id, base_payload)
SELECT DISTINCT ON (feed_id, event_id) feed_id, event_id, base_payload
FROM incoming_events
WHERE base_payload IS NOT NULL
ORDER BY feed_id, event_id, source_file, source_line
ON CONFLICT (feed_id, event_id) DO NOTHING;

INSERT INTO shopper.raw_events (
    feed_id, event_id, source_file, source_line, event_time, event_day, event_type,
    product_id, category, quantity, unit_price_ghs, session_id, customer_id, device, city
)
SELECT DISTINCT ON (b.feed_id, b.event_id)
    b.feed_id, b.event_id, b.source_file, b.source_line, b.event_time, b.event_day, b.event_type,
    b.product_id, b.category, b.quantity, b.unit_price_ghs, b.session_id, b.customer_id, b.device, b.city
FROM incoming_events AS b
JOIN shopper.event_identity AS i USING (feed_id, event_id)
WHERE b.validation_reason IS NULL AND b.base_payload = i.base_payload
ORDER BY b.feed_id, b.event_id, b.source_file, b.source_line
ON CONFLICT (feed_id, event_id) DO NOTHING;

INSERT INTO shopper.event_receipts (
    feed_id, source_file, source_line, event_id, raw_record, outcome, quarantine_reason
)
SELECT
    b.feed_id, b.source_file, b.source_line, b.event_id, b.raw_record,
    CASE
        WHEN disposition.reason IS NOT NULL THEN 'quarantined'
        WHEN (b.source_file, b.source_line) = (r.source_file, r.source_line) THEN 'accepted'
        ELSE 'repeat'
    END,
    disposition.reason
FROM incoming_events AS b
LEFT JOIN shopper.event_identity AS i USING (feed_id, event_id)
LEFT JOIN shopper.raw_events AS r USING (feed_id, event_id)
CROSS JOIN LATERAL (
    SELECT coalesce(b.validation_reason, CASE
        WHEN b.base_payload IS DISTINCT FROM i.base_payload THEN 'conflicting_event_id'
    END) AS reason
) AS disposition;
