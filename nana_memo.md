# Fashion sale readiness

**To** Nana Adjei  
**From** Shopper analytics team  
**Date** 2026-12-17

**Recommendation.** Use the scoreboard for a supervised fashion sale
trial. Rehearse the full sale window before relying on it throughout the
promotion, and agree a daily purchase check with Finance.

**Will we see shopper activity in time?** Yes in the tested runs. During
short tests above the observed flash-sale rate and projected tripled
traffic, the slowest delivered file was available to query in 9.14
seconds, within the 30-second promise. That clock starts when a complete
file lands. During the normal-traffic trial, category counts refreshed
about every minute while new activity was arriving. An email warned the
on-call operator when a delay crossed 30 seconds and confirmed when it
cleared during a live recovery drill. In a controlled Fashion rehearsal,
a separate email flagged a drop in purchases relative to cart additions
while the feed was fresh.

**Can a re-upload inflate counts?** No. Resending the same deliveries
under new file names added zero unique shopper events and zero scoreboard
counts in the re-upload tests. If a repeated event identifier carries a
different payload, the conflicting row is held for review. Purchases are
assigned to the UTC date they happened. Late purchases that arrive after
noon UTC the following day are retained for reconciliation.

**Is the system the right size?** The system handled the tested sale and
growth rates for incoming activity. A simpler intake service also met the
target at normal and projected tripled traffic and produced the same
records. Choose it for intake on current evidence, subject to a sustained
sale rehearsal with the scoreboard running and a recovery check.

**What still needs proof?** Daily purchase totals reconciled to the
sampled shopper feed. Exact agreement with Finance still needs an
independent Finance extract covering the same UTC day and purchases.
The one-minute scoreboard refresh was demonstrated at normal traffic.
Its cadence across a full two-hour flash sale and at sustained tripled
volume remains unverified.
