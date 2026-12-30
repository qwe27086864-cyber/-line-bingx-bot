# Isolated parallel rebuild – first stage

Base: reviewed candidate commit `414e1fef40d2c75db8796d697ba25829eee82af8`.
Do not merge into the deployment branch. Existing data, core IDs, strategy,
risk controls, historical evidence and learning outputs are not modified.
The only database address is a disposable GitHub runner loopback PostgreSQL
instance, enforced by connection identity. No exchange private API, trading,
deployment, production database access or credential operation is provided.

The append-only journal atomically commits each complete twelve-market frame,
ordered active identities, scanner runtime supplied by the caller, outcomes,
and paired Paper intents under a row lock. Exact retries are idempotent.
Changed retries, lost active events, invalid sequence, absent/stale quote and
unresolved gaps fail closed. A reconstructed/replayed old state is not valid
proof of the live old scanner's state. Recovery verifies the committed chain
and projections. A gap seals a shadow epoch; a new epoch is not evidence of
continuous coverage. VST shadow reservations and native ACK locators retain
their identity, without sending orders or claiming fills. Split accounting
uses the prior strict proof and is append-only. Learning output evidence is
isolated, tied to settled fixture inputs and never published. The nine
pinned Git blobs must match the base exactly.

The 240-minute horizon test uses a **virtual fixture clock**. It tests durable
frames, recovery, identity, pairs, and storage; it does NOT prove live 240m
Market or Paper policy results, real exchange fills, or historical VST
accounting. Paper intent counts are not executed Paper results. The fixture adapter invokes the exact pinned Market scanner and persists its
full ordered state and quote request/response tape. It compares interrupted
and uninterrupted fixture streams and runs the unchanged original Paper
capture against the journal projection. The independent public shadow workflow uses 12 markets, original 15-second
frames, a bounded sample profile (DEEP=1, WICK=3, NEG=1; not production config),
one shared strict public quote tape and 252 real minutes, with the original
Paper capture and exits. It rejects incomplete or late frames rather than
reusing previous prices. The failed 2026-12-30 public run (BCH-USDT klines,
109500) motivated one bounded identical public GET retry for the documented
internal error, only on `/openApi/swap/v3/quote/klines`. The original scheduled
frame deadline and both request budgets remain hard bounds; persistent errors,
rate limits, unknown codes and late data still terminate. The same response
is shared by both scanners. This is not an order retry or a change to the
production strategy. Ticker receipt time is not exchange event-time proof.
Approved production data provenance and complete Paper learning
batch flow, all deployed VST consumers and independently verified full legacy
state or natural drain are still required. The actual original core model
artifacts and production rows have not been verified, copied, or altered.

Before any production cutover, verify exact deployed versions and every
consumer, independent history/core/learning inventory and backup hashes,
full legacy active event identity/content/status or true independently proven
natural drain, atomic Paper learning batch fences, complete same-input
twelve-market real 240-minute results, zero new unmatched/expired signals
and reconciled actual venue accounting, all service health, rollback
ability and zero remaining old credential sessions/dependencies. No automatic
production readiness flag or credential revocation exists in this stage.

### Independent learning batch verification

`rebuild.learning_batch` runs the unchanged V1/V4C/V5C discovery inside a
repeatable-read transaction on the disposable schema. Its explicit receipt
binds the algorithm fingerprint, exact content hashes/counts of input tables,
prior and resulting learned tables, and original completed run ID. It commits
with the original algorithm writes or rolls back entirely, rejects conflicting
retries and stale planned source snapshots, and never publishes. The tests
use synthetic fixtures and check a concurrent new policy outcome can commit
while an existing learning snapshot remains stable. This is not proof of
the currently running legacy Paper learner's complete batch handoff or
production learned state.

### Complete routing batch fence (offline shadow only)

The original journal could persist the frame and Paper pair before recording
VST reservations separately. A process interruption could therefore leave a
valid-looking frame with a missing VST reservation. `RoutedJournal` is a
separate opt-in isolated journal: it requires a pinned core inventory and
independently captured original router decisions for every Paper side/core,
including ineligible decisions, and matches exactly the eligible reservations.
A frame, both Paper sides, all eligible reservations and its immutable receipt
commit atomically; missing decisions, missing/duplicate reservations, changed
retries, expired/out-of-frame timestamps, and unsealed recovery fail closed.
It cannot submit or resend orders, and does not change TTL, trade rules or
learning. No production switch or migration is included. It verifies the
provided independent decision matrix and durable projection; the test fixture
does not establish real deployed router eligibility, ACK resolution, fills,
or zero live missed/expired signals. The existing native ACK locator and
strict split-fill accounting proofs remain unchanged.

### Bounded original-submit-time ACK history (candidate only)

The existing reviewed VST transport searched the most recent 100 orders for
the same symbol after a direct ACK lookup failed. A still-unresolved original
order can be outside that page. The opt-in exact-copy patcher
`rebuild.prepare_vst_ack_history` retains the native-ID locator, existing
single POST, durable intent, 30-second per-ID history cooldown, original
endpoint cooldown/quarantine and identity/position verification. It changes
only the one existing history GET to a bounded window around the original
durable submission timestamp (120s before, at most 600s after, no future
query), with the same 100 result cap. The window is a lookup selector, not a
new signal lifetime or an inference of absence/no fill. Incomplete/full
pages, conflicting aliases, wrong native IDs, ambiguous identity, and
missing/invalid timestamps remain unresolved. No safety gate is bypassed.
The existing reviewed source bundle is required and its four hashes must
match. It is not evidence of the deployed source revision or the root cause
of every actual ACK failure. No real private API calls or orders occur in
the fixtures; the new exact-copy source integration was tested locally.

### Public horizon opportunity window

Run 52614443823 finished all 1008 shared frames on 12 markets, 14 Paper
capture sides, maximum capture 5967ms, 2 restores, 6050 public requests
and 5 recovered public quotes. It failed the final required actual horizon
evidence gate; the first Paper pair appeared around elapsed minute 49,
after the initial 12-minute opportunity window. No acceptance was emitted
and the exact complete Market/Paper outcome counts were not logged.
The next run uses 330 real minutes (90-minute opportunity window before
240-minute horizons); the original requirement for positive complete
non-control Market outcomes AND actual Paper policy outcomes remains
unchanged. Same 12 markets, 15-second frames, strategy profile, 12000/40
request budgets, safe quote retry and TTL. Terminal failures now print
actual count metrics when the opportunity window is insufficient. It
still cannot prove live legacy state transfer or VST actual execution.
