# Protect accepted events across retries and re-uploads

- Status: Accepted for the lab
- Date: 2026-12-16
- Owner: Streaming pipeline maintainer

## Decision

Use `(feed_id, event_id)` for event identity and
`(feed_id, source_file, source_line)` for each physical arrival. Compare
the 12 decoded source fields before normalization. A matching payload in
a renamed file gets a repeat receipt. A different payload goes to
quarantine and preserves the original. An arrival with a separate
validation problem keeps that problem as its primary quarantine reason.

Within a batch, choose the first complete payload in file and line order
for a well-formed ID. Across batches, preserve the first recorded
payload. A complete row with a validation error can establish that
reference, though it contributes zero to accepted events.

## Alternatives and trade-offs

A checkpoint, file name, or batch ID alone cannot recognize a payload in
a new file. Keeping only the latest version could overwrite a real
purchase with a conflicting copy because the feed carries no correction
version. The first-reference rule protects published totals, but a
conflicting payload delivered first remains possible. The stream owner
must investigate such conflicts using their source records.

## Consequences

A fresh simulator run must get its own feed identifier. Restarts and
re-uploads use the existing identifier. The integration check verifies
a failed write rolls back, a retry does not add receipts, and a renamed
resend does not add an accepted event. The category scoreboard consumes
the outbox created from unique accepted events. The
[end-to-end replay](../docs/pipeline_verification.md#stage-4--end-to-end-verification)
verified that raw and scoreboard counts stayed stable.
