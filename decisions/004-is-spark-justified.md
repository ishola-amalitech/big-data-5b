# Use the simpler reader for ingestion at the tested volumes

- Status: Accepted for the lab evaluation
- Date: 2026-12-17
- Owner: Streaming pipeline maintainer

## Decision

The simpler folder reader is sufficient for file-to-PostgreSQL ingestion
at the measured normal and projected tripled volumes. Polling every two
seconds met the 30-second freshness target in both tests and produced the
same stored data as Spark. Prefer this design for
ingestion at those volumes, subject to a sustained run with the live
scoreboard before production adoption. Keep the existing Spark pipeline
for the lab's required streaming and recovery exercises.

## Evidence

The `cohort_1` simulator landed 26.04 source rows/s in normal mode and
63.87 rows/s in a three-minute flash-sale sample. Projected tripled normal
traffic is 78.11 rows/s using the unrounded baseline. Source rows include
views, cart additions, purchases, repeats, and malformed records. The
sample rates describe the simulator workload.

Both ingestion designs were tested sequentially under the same **2 CPU
and 4 GiB** container limits. They received the same files at the same
arrival cadence for each workload. The measurement ended when an
independent observer could query committed receipts and accepted raw rows.

| Workload | Achieved source rows/s | Spark maximum | Folder reader maximum |
| --- | ---: | ---: | ---: |
| Normal | 26.04 | 8.039 s | 2.033 s |
| Above projected tripled volume | 85.32 | 9.067 s | 3.027 s |

All 124 files met the 30-second target in each design. Row comparisons
found identical raw events, identities, receipts, and scoreboard outbox
events for both workloads after excluding write metadata. The folder
reader's isolated retry check also kept the raw count stable on a retry
and a renamed resend. A separate file landing just after a 60-second
poll waited 58.141 seconds, exceeding the target even at low load.

On the Spark-only staircase, the step requested at 70 rows/s achieved
69.24 and cleared every file within 9.139 seconds. The highest passing
one-minute burst was 1,359.86 rows/s, with a 20.450-second maximum and
309 files still awaiting visibility when generation stopped. At
2,719.45 rows/s the generator reached its target to within 1%, and 1,552
of 2,018 landed files exceeded 30 seconds by the end of observation.
The passing burst and backlog do not establish sustained capacity.
See the [load staircase](../latency_report.md#spark-load-staircase) and
[folder reader comparison](../latency_report.md#folder-reader-comparison)
for full run IDs, requested rates, durations, settings, and reconciliation.

## Alternatives and trade-offs

- **Two-second folder polling.** Today and at tripled volume, one reader
  can process the tested files with the existing completed-file publisher,
  product catalogue, and atomic PostgreSQL writer. Keep the freshness
  observer and the existing downstream aggregation. On restart the reader
  rescans the ready folder and the database skips committed positions.
  Measure restart time on a larger retained backlog before deploying it.
- **Spark Structured Streaming.** Spark brings checkpointed source progress,
  parallel file processing, and stateful event-time aggregation for the
  scoreboard. It adds a JVM, query startup and micro-batch scheduling costs,
  state and checkpoint management, and more tuning and recovery steps. Both
  designs still share the PostgreSQL write path. The scoreboard's existing
  event-time and recovery evidence is documented separately in
  [pipeline verification](../docs/pipeline_verification.md).
- **One-minute folder polling.** The isolated test missed the freshness
  target because a file waited for the next scan. This interval is unsuitable
  for ingestion even though the scoreboard has its own roughly one-minute
  refresh requirement.

## Consequences and revisit criteria

The pipeline maintainer should start a new capacity comparison when
expected sustained ingestion exceeds the reader's highest tested rate of
85.32 source rows/s, or when the reader misses the 30-second target under a
representative sale workload. Use the measured Spark burst range above
85.32 and up to 1,359.86 rows/s to select further matched test rates. Switch
the ingestion recommendation at the first rate where the reader repeatedly
misses the target and Spark meets it on the same sustained input with the
scoreboard running. The crossover volume is currently unmeasured. The
2,719.45 rows/s Spark miss rules out relying on this tested configuration
for that burst.

Before adopting the simpler reader, the pipeline maintainer should run a
representative two-hour promotion with the scoreboard active and rehearse
restart against a retained backlog. The on-call operator should continue
to use the 30-second visibility alert and check the ready folder and
database receipts when it fires. The two-hour workload, concurrent
scoreboard freshness with the simpler reader, and that reader's capacity
ceiling remain unverified.
