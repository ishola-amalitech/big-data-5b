# Write each Spark micro-batch in one PostgreSQL transaction

- Status: Accepted for the lab
- Date: 2026-12-16
- Owner: Streaming pipeline maintainer

## Decision

Use Spark `foreachBatch` to copy accepted and malformed source rows into
a PostgreSQL temporary table. SQL inserts the event identity reference,
normalized raw event, and receipt in one transaction. Use the receipt key to
skip source positions already committed. A write error rolls back the
entire batch so Spark can retry.

## Alternatives and trade-offs

A standard append through JDBC is simple, but it would need additional SQL
for matching existing IDs and atomically accounting for each row. Writing
the raw events and quarantine separately would permit readers to see half
a committed batch. The chosen approach adds SQL and a driver-side copy,
and limits each ingestion trigger to a configurable number of files. The
[load test](../latency_report.md#spark-load-staircase) measured that writer
at the configured 32-file limit and a two-second ingestion trigger.

## Consequences

A transaction-level advisory lock serializes cooperating writers within a
feed. The Spark checkpoint still tracks the source position. PostgreSQL
retains its own receipts so it can safely handle a retry after a commit.
The on-call operator should preserve the checkpoint and check database
receipts when Spark reports a batch failure.
