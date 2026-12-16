# Module 5B data findings

## Major findings and what they change in the build

The figures below come from the ten-minute sample of **15,639 rows in 200
files**. See [row reconciliation](#row-reconciliation) for the outcome of every row.

- **A repeated ID can be a resend or a conflict.** We found 131 identical extra
  payloads and 52 IDs with conflicting fields. PostgreSQL writes need to compare
  the event payload and protect the scoreboard from duplicate increments.
  Identical resends leave counts unchanged. Conflicts need a record for review
  and must preserve the published counts until resolved. Test a renamed-file
  replay and a mid-batch retry against both raw events and scoreboard totals.
- **Files need shape and readiness checks.** Seven files lacked a header, two
  had an `ab_variant` header, and 40 rows had the wrong field count. Use an
  explicit schema, preserve the first data row when the header is absent, and
  quarantine short rows with their source location. The generator can expose a
  filename while it is still copying it. Test that the reader can wait for a
  completed file without losing it on retry.
- **Event time determines the reporting day.** We found 48 missing or
  impossible dates and 45 valid events from an earlier UTC day than their file
  timestamp. Parse supported dates into UTC, quarantine unusable dates, and
  define when a valid late purchase can update a previous day's total. Measure
  the 30-second freshness target using file landing and database visibility.
  The age buckets in this profile are diagnostic.
- **Normalizing labels protects the category scoreboard.** We found 7,661
  event-type aliases, including 63 `checkout` rows. Map them to the three
  scoreboard actions. Resolve incoming category disagreements against the
  verified product catalogue and preserve the original label for review.
  Blank customer or session fields can still describe a countable event.
- **A parseable price can still be wrong.** We found 184 integer amounts
  labelled `GHp`, two malformed pesewa amounts, and 49 prefixed or grouped
  prices that disagreed with the product reference. Use decimal conversion for
  pesewas and record a quarantine reason when the amount cannot be trusted.
  Keep the raw amount and unit in the diagnostic record for Finance review.

## Scope and evidence

We profiled the supplied generator’s unmodified `cohort_1` CSV files from
2026-12-16. The three-minute sample sits directly in `landing/`. The longer
sample uses a separate subdirectory because the generator restarts its
pseudorandom sequence when given the same cohort. Treat each run as a separate
input for the diagnosis.

The [profiler](jobs/profile_feed.py) reads completed files with a CSV parser,
checks each file’s data-record count against the generator log, then checks
the log’s run totals. It applies the explicit base schema and recognized
optional field. For each finding it saves an aggregate count and one
file-and-record location. The record number is one-based and excludes any
recognized header. Local evidence files stay under `work/logs/`.

| Run | Input | Evidence directory |
| --- | --- | --- |
| Three-minute sample | `landing/` | `work/logs/milestone-1-20261216T102100Z/` |
| Ten-minute sample | `landing/milestone-2-20261216T103724Z/` | `work/logs/milestone-2-20261216T103724Z/` |

All 4,670 IDs found in complete rows in the short run reappeared in the
longer run. Only 12 of those shared IDs had any identical base payload across
the two runs. The saved overlap check explains why we isolated the
generated runs. The replay test will use the generator’s replay option to
resend existing payloads.

## Findings ranked by risk to revenue

Counts in this section can overlap. A short row counts under the file-shape
check because its missing fields cannot be interpreted. Purchase-specific
finding counts cover rows with a readable purchase event type.

Counts are data rows unless the finding is labelled as a file count.

| Risk | Finding | Short / long | How we detected it and what it could change |
| --- | --- | ---: | --- |
| High | Identical event payload repeats | 26 / 131 | Matched base fields for a repeated ID. Counting every copy can inflate purchases and funnel activity. |
| High | Conflicting event IDs | 12 / 52 | Compared the base fields for a repeated ID. An overwrite can move a purchase across categories or change its event type or day. |
| High | Headerless CSV files | 2 / 7 | Compared the first record with the supplied layout. Forcing a header would silently drop the first event in each of these files. |
| High | Rows with too few or unexpected fields | 10 / 40 | Counted parsed CSV fields against the file layout. Silently filling missing fields can create incomplete purchases or hide bad rows. |
| High | Missing or impossible dates | 12 / 48 | Tried the supported timestamp patterns. Guessing a date can misstate one day's purchases and its Finance check. |
| High | Valid older event times | 188 / 607 | Compared event time with the file timestamp. Assigning an old purchase to the file's day can overstate today's sales and understate an earlier day's sales. |
| High | Event-type aliases | 2,280 / 7,661 | Matched spellings with the generator's view, cart, and purchase groups. Dropping the purchase aliases would undercount sales. |
| Medium | Amounts in pesewas | 51 / 184 | Found integer amounts labelled as pesewas (GHp) and checked the converted amount against the observed catalogue price. Treating pesewas as cedis makes positive amounts 100 times too large. |
| Medium | Malformed amounts labelled as pesewas | 0 / 2 | Checked that GHp amounts use integer text. A missing marker or mixed-format amount cannot support a value calculation. |
| Medium | Missing or unverified prices | 34 / 106 | Checked missing markers and compared parsed prefixed or grouped amounts with the product reference. A plausible-looking amount can still bias the value attributed to a purchase. |
| Medium | Nonpositive quantities | 31 / 82 | Checked that the quantity was a positive integer. Zero or negative quantities corrupt units and purchase value if treated as ordinary purchases. |
| Medium | Missing or unknown products | 34 / 111 | Checked IDs against the supplied catalogue. Guessing a product can misattribute activity and value. |
| Medium | Category aliases | 26 / 72 | Compared normalized labels with the supported names. Spelling and space differences can split one category. |
| Medium | Category disagrees with known product | 22 / 57 | Checked the mapped label against the catalogue. Counting the incoming label can move sales to the wrong category. |
| Lower | CSV files with an extra-column header | 0 / 2 | Matched the documented optional field in the header. A fixed 12-field reader could reject these otherwise valid files. |
| Lower | City containing a quoted comma | 4 / 34 | Parsed the record with a CSV reader. Splitting on commas would misread a valid row. |
| Lower | Missing session IDs | 32 / 70 | Found blank session fields. This limits session analysis while the event can still count toward its category. |

The alias check identified 21 / 63 `checkout` rows in the short and long samples. The generator explicitly calls these purchases.
At least 1 / 1 purchase rows had a bad or missing date. This count uses rows with a readable event-type field.

Valid forms checked in both runs include timestamp strings with an offset,
epoch milliseconds, the day-first export format, anonymous customers, and
Lagos as a city. Reading those as errors would throw away valid activity.

| Other observations | Short / long |
| --- | ---: |
| Anonymous customers | 2,005 / 6,716 |
| Lagos city | 456 / 1,615 |
| Valid UTC-text timestamps | 3,747 / 12,432 |
| Valid timestamps with an offset | 617 / 2,023 |
| Valid epoch-millisecond timestamps | 253 / 842 |
| Valid day-first minute timestamps | 79 / 254 |
| Events over 30 minutes older than the file timestamp | 23 / 64 |
| Events from a prior UTC day | 19 / 45 |
| Files with an older minimum event time than the previous file | 29 / 96 |
| Products with corroborated prices from plain GHS rows | 26 / 26 |

Event-time regressions across file sequence show why the job needs an
event-time policy. A separate arrival-order test will verify how the
streaming job handles actual out-of-sequence deliveries.

## Proposed handling

### File shape and identity

Recognize the documented 12 fields and the optional thirteenth field,
`ab_variant`. The optional field is experiment metadata. Keep the first data
record in a headerless file and accept it when its position and fields match a
supported layout. Quarantine rows with the wrong number of fields. The
generator sometimes copies to the visible filename instead of atomically
renaming a temporary file. The offline profile opened files after the run
finished. Streaming ingestion still needs a check that a visible file is
ready to read.

Within a run, compare the original 12 event fields for each `event_id` before
normalizing them. For a well-formed ID, the profiler takes the first
structurally complete payload in file sequence and record order as its
reference. A valid identical repeat contributes zero additional events.
A different payload for the same ID is a conflict and has no authority to
replace the reference.
Keep the ID and source location available for diagnosis. The streaming design
still needs an explicit rule for conflicts that arrive out of order, where the
first visible payload can differ from the first generated payload.

A known product belongs to the category in the supplied catalogue. Normalize
aliases and use that catalogue to resolve inconsistent category labels while
preserving the original category value for review. Quarantine missing or
unrecognized product IDs until the product can be verified. Carry blank
customer IDs as anonymous and blank sessions as missing. Both can still
contribute to the category scoreboard when the event is otherwise valid.

### Dates, prices, and quantities

Parse the supported event-time formats into UTC, including the day-first
format at minute precision. Place missing or impossible dates in quarantine
with the specific date reason. File timestamps give an approximate reference
for event age during this diagnosis. A prior-day purchase belongs to the day
of the purchase. The streaming milestone will decide how a late arrival is
included, deferred, or sent for reconciliation. Events with valid older
timestamps remain eligible in this offline profile.

The generator labels an integer amount in pesewas as `GHp`. Divide the amount
by 100 using decimal arithmetic, so 1,250 pesewas becomes GHS 12.50. Plain
GHS observations corroborated each product’s fixed simulator price. A
prefixed or comma-grouped price can be parsed as a number, but the amount must
agree with the product price before it is trusted in this lab. Quarantine
unverified amounts, missing prices, and nonpositive quantities. Calculating
the actual revenue effect requires an independent Finance extract for the same
day and population.

## Row reconciliation

| Metric | Three-minute run | Ten-minute run |
| --- | ---: | ---: |
| Files | 60 | 200 |
| Source data rows | 4,718 | 15,639 |
| Accepted unique events | 4,563 | 15,076 |
| Quarantined rows | 131 | 435 |
| Valid repeat rows excluded from counts | 24 | 128 |
| Accepted views | 3,872 | 12,697 |
| Accepted cart additions | 568 | 1,945 |
| Accepted purchases | 123 | 434 |

| Primary quarantine reason | Three-minute run | Ten-minute run |
| --- | ---: | ---: |
| Wrong field count | 10 | 40 |
| Invalid date | 10 | 39 |
| Missing date | 2 | 9 |
| Missing product | 24 | 59 |
| Unknown product | 10 | 50 |
| Invalid quantity | 30 | 81 |
| Missing price | 20 | 56 |
| Malformed pesewa price | 0 | 2 |
| Unverified formatted price | 14 | 49 |
| Conflicting event ID | 11 | 50 |

A row with a blocking validation issue goes to quarantine first. A valid
repeat of the reference payload goes to the repeat bucket. Every other valid
reference payload contributes once to the accepted count. The profile gives
each quarantined row one primary reason and keeps all observed findings as
diagnostics. These are expected outcomes for the streaming implementation.
They have been measured from the source files with the profile.

### Streaming validation check

On 2026-12-16, Spark Structured Streaming processed the ten-minute sample
on the Compose container capped at 2 CPUs and 4 GiB. The validation output
contained 15,639 rows from 200 files, each with a distinct filename and line
number. Field validation passed 15,254 rows and quarantined 385. The nine
validation reason counts matched the offline profile once the 50 primary
event-ID conflicts were reserved for the database write stage.

The 440 purchase rows that passed field validation include the 434 expected
unique purchases, five valid repeats, and one conflicting payload. The
database write stage will resolve those six rows before updating the
scoreboard. In a separate live probe, Spark read a headerless event delivered
after the query started and normalized `checkout` and its `GHp` amount.
The validation and verification logs are under
`work/logs/stage1-final-20261216T134128Z*`.

## Reproduce the profile

From the repository root, use the locked host environment and the saved
unmodified inputs and generator logs. The longer run used the generator’s
default three-second interval. The host profiler used Python 3.14.10. This
diagnosis reports row counts and coarse event ages.

```bash
uv sync --locked

short_run=work/logs/milestone-1-20261216T102100Z
uv run --locked python -m jobs.profile_feed landing "$short_run/generator.log"

long_run=work/logs/milestone-2-20261216T103724Z
input_dir=$(cat "$long_run/input-path.txt")
uv run --locked python -m jobs.profile_feed "$input_dir" "$long_run/generator.log"

uv run --locked python -m unittest discover -s tests -v
```

To regenerate a comparable development sample, use the generator with
`--cohort cohort_1 --minutes 10` and a fresh directory under `landing/` as
`--out`. The run’s wall clock determines event timestamps. Use the saved
files and log to reproduce the exact counts documented here.
