# Module 5B: Live Shopper Activity at Kloud Kart

## Spark Structured Streaming Lab

Kloud Kart wants to watch its shoppers as things happen, not read about them in tomorrow's report. Nana Adjei, Head of Operations, has funding for one attempt at this before the money moves elsewhere.

The work is not simply "stream events into a database." It is deciding what "fast enough," "trustworthy," and "copes without me calling anyone" mean here, on ordinary hardware with no cloud budget, and proving, rather than promising, that the system works. It is also deciding, from your own measurements, whether this job needs Spark at all.

This lab follows Module 5A, where you ran Spark on data at rest. Here, the same engine meets a live feed and must keep running when things go wrong.

## Background

Kloud Kart is a Ghana-based e-commerce retailer selling phones and accessories, appliances, fashion, and groceries. It is growing fast enough that promotions now visibly strain the site.

- **Order volume:** roughly 4,000 orders per day
- **Flash sale impact:** doubles normal traffic in a two-hour window
- **Promotion frequency:** several flash sales per month
- **Growth:** expected to roughly triple within a year
- **Queue migration:** no requirement to replace the folder feed with a message queue, but Nana has been burned by work redone from scratch and does not want a repeat

## Problem Statement

Right now Nana learns what shoppers did from a report landing the next morning. Last month's flash sale on phone accessories is the example she keeps raising: shoppers were adding to cart without checking out, a clear signal the discount was not enough, and nobody saw it in time to act.

Marketing funded this as a trial only: miss the fashion sale five weeks out and the budget moves to a third-party dashboard, taking shopper analytics out of her team's hands. Nana chose this over an off-the-shelf tool and answers for it if the trial fails.

Nana wants:

- Live queries on shopper events (views, cart additions, and purchases) under 30 seconds old
- Trustworthy numbers:
  - One day's purchases must match Finance exactly
  - Events must not be counted twice
- A system that survives a hiccuping feed, including files that arrive out of order or are resent
- Proof from a real run, not an assurance that it should work
- A live scoreboard, per category, for view, cart, and purchase counts, updating roughly every minute during a promotion and queryable from the analyst's database
- A system-generated alert when the numbers stop being fresh

A developer favors polling the folder every minute; someone floated Kafka. Nana has also heard that Spark is for "big data" and asks, fairly, whether Kloud Kart has any. She wants a real answer, without paying for what it does not need.

## Resources Given

- `event_generator.py`: the web team's feed simulator
  - Its `--rate N` option paces the feed to approximately N events per second for load tests.
  - Its `--sink kafka` option publishes the same feed to a topic instead of the folder.
  - The script header explains both options.
  - It is run under the cohort specified by the instructor.
  - It drops CSV micro-batches of shopper events into a folder every few seconds, as production does.

- `docker-compose.yml`: provides PostgreSQL and a Spark 4.1.3 container
  - The container includes the PostgreSQL JDBC driver and Kafka connector.
  - Nothing else needs to be installed on your machine beyond Docker and Python.
  - Spark is pinned to 2 CPUs and 4 GB of memory so measurements are comparable.
  - The container sees the `landing/`, `checkpoints/`, and `jobs/` folders.
  - The Compose comments cover what to do if shared folders on your machine are slow.
  - Two optional profiles add:
    - `kafka`: a single-node Redpanda broker that speaks the Kafka API
    - `alerts`: a local Mailpit mail catcher

- `.env.example`: shows the variables to configure
  - Copy it to `.env` and use your own values.
  - Never commit `.env` or write passwords into committed configuration.

### Starting the Environment

```bash
docker compose up -d --build
docker compose exec spark spark-submit \
  /opt/kloudkart/jobs/<your_job>.py
docker compose --profile kafka --profile alerts up -d
```

The feed is messy on purpose and contains undocumented problems. Finding, documenting, and proving that the pipeline copes with them is graded; not everything that looks wrong actually is.

## Constraints

- PostgreSQL is the analytics database and is not changing.
- Everything runs on ordinary hardware: no cloud budget.
- No password may be written down anywhere, including code, reports, or committed configuration.
  - A past security review flagged a departed contractor's plaintext passwords.
  - Repeating that would fail the same audit.
  - This requirement is non-negotiable.
- The pipeline must be provably duplicate-safe:
  - Against a whole-afternoon re-upload, such as last month's outage
  - Against files that arrive later than their events suggest
- Nana wants a plain yes-or-no for both raw events and scoreboard counts, with a reason.
- The freshness bar is 30 seconds from file landing to queryable rows.
- Every throughput or latency number reported must state the CPU and memory used for the measurement.

## Deliverables

1. **Written diagnosis**
   - Create `data_findings.md`.
   - Identify every problem found.
   - Explain how each problem was detected.
   - Describe its effect on Nana's numbers if uncaught.
   - Reconcile every row from top to bottom.
   - Rank findings by danger to revenue.

2. **Working pipeline**
   - Build a Spark Structured Streaming job.
   - Provide SQL for every table it writes, including the scoreboard.
   - Reproduce end to end in the provided containers using only the feed and `.env`.

3. **Key decisions**
   - Write ADRs covering:
     - How PostgreSQL writes are performed
     - How raw events and scoreboard counts remain duplicate-safe
     - How late data is handled
   - Create `latency_report.md`:
     - Report measured landed-to-queryable time
     - State whether the 30-second target was met

4. **Load test and "Is Spark justified?" ADR**
   - Measure the normal feed's actual event rate.
   - Use `--rate` in steps that exceed today's volume, tripled volume, and a flash sale.
   - Continue until freshness breaks or the generator's ceiling is reached.
   - Record, for each step:
     - Asked-for rate
     - Achieved rate
     - Landed-to-queryable time
   - Name the tested CPU and memory in the report.
   - The ADR must argue from the measurements and address:
     - What a simpler design needs today and at tripled volume
     - What Spark buys and costs here
     - The volume at which the answer would flip
     - The final verdict
   - Either verdict can earn full marks if it follows from the evidence.

5. **Freshness alert**
   - Alert when landed-to-queryable time exceeds 30 seconds.
   - Reach a channel someone would see:
     - Mailpit email
     - Local webhook
     - Demonstrated log alert
   - Show the alert firing and clearing on a real run.
   - State who acts on the alert and the first action they take.
   - Defend the threshold, check interval, and repeat behavior.
   - Prevent repeat alerts from becoming as useless as no alert.

6. **Runbook and post-mortem**
   - Create `runbook.md` and `postmortem.md`.
   - Base both on the Incident Drills below.

7. **One-page memo to Nana**
   - Use business language and no tool names.
   - Answer what Nana is hoping for.
   - Give a yes-or-no answer on re-upload risk.
   - State whether the system is the right size.
   - State what could not be verified.

8. **One improvement beyond the brief**
   - Build one meaningful improvement.
   - Justify its value to Nana or to whoever watches the scoreboard.

## Incident Drills

A system Nana can leave running must survive the day it breaks. Two drills happen during the lab while the pipeline is running on a live feed. The instructor selects the moment and gives no warning.

### Drill 1: Job Dies Mid-batch

The instructor kills the streaming job while it is writing.

1. Bring the job back using only the runbook.
2. Reconcile against the feed.
3. Prove raw events and scoreboard counts are exactly right:
   - Nothing is lost.
   - Nothing is counted twice.
4. Explain what was in flight when the job died and what happened to it.

### Drill 2: Checkpoint-incompatible Change

Nana asks for a change to how the scoreboard is aggregated. The instructor gives the exact change on the day.

The change modifies query state, so the job cannot simply restart from its existing checkpoint.

Decide how to ship it:

- What happens to the old checkpoint
- How the new scoreboard gets correct history for the day so far
- How the switch-over proves that:
  - Nothing is counted twice
  - Nothing is skipped

## Runbook

`runbook.md` is for an on-call teammate who has never seen the code.

It must explain:

- How to start and stop the job
- How to check whether the job is healthy or stuck
- What to do when the freshness alert fires
- Step-by-step recovery for both drills
- When it is safe to delete a checkpoint
- When it is not safe to delete a checkpoint

Test the runbook:

- Someone else must be able to follow it cold.

## Post-mortem

`postmortem.md` must cover one drill in a blameless format.

Include:

- A timeline with timestamps from the logs
- How the issue was detected
- How long detection took
- The effect on Nana's numbers and for how long
- Contributing factors
- What went well
- Follow-up actions with an owner for each
- A description of what the system allowed to happen, not who did something wrong

## Stretch: Swapping the Folder for a Queue

The stretch work is not required to pass. Nana does not need a queue today, but she has been burned by rework, so demonstrate what the swap would really cost.

1. Start the Kafka profile and create a topic.
2. Run the generator with `--sink kafka`.
   - The same feed arrives as one message per row.
   - The script header describes the message layout.
3. Point the same job at the topic instead of the folder, changing as little as possible.
4. Land the same tables with the same guarantees.
5. Replay the re-upload onto the topic using `--replay` with `--sink kafka`.
6. Prove that the replay is still duplicate-safe.

Write an ADR on the swap. It must cover:

- What changed in the code and what did not
- Where the job position is recorded:
  - Spark checkpoint
  - Broker consumer-group offsets
- Why position recording matters if the job restarts or the checkpoint is lost
- What topic partition count means for ordering and scaling
- How long the broker retains messages
- What retention means for recovery
- Whether Kloud Kart should make the swap and when

## Grading Rubric

| Objective | What Is Assessed | What "Good" Looks Like |
| --- | --- | --- |
| Analyze | Quality of the data diagnosis | Every problem is found and categorized. Reconciling counts quantify each issue and state its risk to revenue. |
| Apply | Quality of the ingestion pipeline | A streaming query, rather than a timed script, picks up files as they land and keeps running. The 30-second target is met and shown with real measurements. |
| Apply / Create | Quality of processing | Malformed rows are quarantined, not dropped or crash-causing. Late data follows a defended threshold. Raw events and scoreboard writes are proven idempotent. |
| Evaluate | Quality of reasoning | Every judgment call is named and defended, with the cost if wrong. Real alternatives are considered. A plain answer addresses tripling and swapping to a queue. |
| Evaluate | Load test and "Is Spark justified?" ADR | The ADR uses repeatable measurements at stated CPU and memory. It includes asked-for and achieved rates and per-step latency. It finds the breaking point or names the generator ceiling. The verdict follows from the evidence. |
| Apply / Evaluate | Operations and freshness alert | A real slow or paused run demonstrates the alert firing and clearing. It is delivered somewhere a person would see. The threshold, check interval, and repeat behavior are defended. |
| Evaluate / Create | Incident recovery, runbook, and post-mortem | Both drills are recovered with reconciliation proving no loss or duplication. A checkpoint-breaking change is shipped deliberately, history is rebuilt, and the switch-over is proven. The runbook works for someone new. |
| Evaluate / Create | Quality of client output | A memo Nana can act on answers her criteria, including re-upload safety and right-sizing. |
| Create (stretch) | Queue swap | The topic-based job preserves guarantees and re-upload safety with minimal change. The ADR covers offsets, consumer groups, partitions, retention, and a dated recommendation. |
