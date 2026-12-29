# Isolated candidate evidence — 2026-12-29
No production deployment, revocation, order submission, replay, database write,
or change to existing learning results is authorized by passing these tests.

## Signal expiry
Latest confirmed five expirations: one ENTRY_ACK_PENDING and four EXIT_ACK_PENDING.
The reviewed VST source copies discard successful POST responses, then use the
client-order-ID lookup and exact history fallback. The candidate records a
correlated numeric native order ID in the existing durable pending-intent/audit
transaction and uses it as the first read-only GET locator. It does not regard a
POST response as a fill, relax the existing full order verifier or position
ownership checks, retry POST, bypass rate-limit cooldown, or extend the signal TTL.
If the response is missing, contradictory or not durable, the original
client-ID/history path remains. There is no promise of eliminating expiry when
the venue/network cannot confirm orders before the deadline.

11 local pure offline tests passed; 10 integration tests passed against the
hash-pinned reviewed source copies using fake exchange and disposable SQLite.
The exact deployed source parity is not yet verified. The original reviewed
source copies are intentionally outside this repo. The CI offline job reproduces
the 11 pure tests; the source integration test requires explicit reviewed copies
and checks both SHA-256 before outputting a new candidate directory. No live
orders or credentials are part of either test.

## Market and Paper
The v3 manifest preserves event insertion order as part of checksum and resumes
in that order, including exact event content and cache behavior. Re-run frozen
stats, real launcher smoke, Paper atomic/discovery and legacy-epoch tests
together. The 252-minute public-quote run is separate: 52483662735. Original
run 52461047724 failed on FOLLOW_CACHE mismatch; do not treat it as a pass.

The first production legacy process is not cooperative and cannot currently
seal its full runtime. The natural-drain proof is a standalone synthetic
rehearsal only. It must not be mistaken for an actual live active-set census,
proof of all consumers' epoch routing, a first migration, or production
authorization. No invented checkpoint, forced stop, schema mutation, credential
revocation, or historical repair to simulate a successful handoff.

A real cutover requires exact deployed VST source and source-specific response
evidence, fresh matched acceptance with unchanged TTL and no new misses,
complete real legacy Market event ID/content/status handoff with clock/cadence
proof (or equivalent independently demonstrated natural drain), Paper complete
learning batch and reader inventory, four unchanged retired learning tables,
all services healthy including Shadow V2, ownership and authentication checks,
and zero old credential sessions/dependencies before revocation.

## Exact-byte source provenance and legacy export evidence — follow-up
At 20:08 Sydney, systemd effective service command was the original VST
vst5.py --demo and original feedback_sync.py. Both processes active since
01:49:35 UTC, restart counters zero. Working directory is the actual installed
directory, outside the authorized source-read scope. This proves executable
path and service liveness, not the exact contents of the running Python code.
Do not use the allowed-command interface to circumvent the source-read scope.

The originally staged local copies had one appended newline in the temporary
transfer. Logic unchanged, but SHA-256 is byte-sensitive. Corrected the patcher
to match exact bytes returned by the approved source reader for the four
reviewed code files, with size checks (19315, 11052, 30141, 11967 bytes). The
patcher now requires all four exact reviewed files before producing a candidate.
Re-ran 11 pure tests, 10 reviewed-source integration tests and 4 new tests using
the actual reviewed Store, request and feedback pair/cache-fingerprint code.
All passed. The ACK locator is ignored by existing feedback pairing and
fingerprinting, including review disposition. Reviewed copies are not actual
deployed-file attestation.

The added 3 negative acceptance tests use the exact three Git blob SHAs of
pinned Market commit 568422fdb23a68ff21fb580dfe93f4316142bf7e. They demonstrate
the old HTTP status only exports bounded recent diagnostic rings (30 events,
20 controls, 30 finals), not the full ACTIVE IDs, private horizon cursor or
runtime caches. The actual old capture statement can add an in-memory event
before a simulated DB save failure; the old q() swallows the DB exception.
Therefore durable rows and status/event counts cannot prove no unexported
memory state. The source exposes no cooperative stop/seal/export route.
Passing these negative tests explicitly means the first real legacy transfer
remains blocked. Never manufacture a manifest or silently discard old events.

Remaining evidence: an operator-authorized code-only snapshot or deployment
receipt of the actual VST files, checked against the exact reviewed four-file
hash inventory and service process start evidence. No config/secrets, DB
files, real orders or private logs are needed for that code check.
For Market, the true live runtime needs a cooperative complete export or a
separately proven natural-drain protocol with a shared formal event boundary,
full activity/settlement audit, and all consumers and learner batches safe.
Do not inject code into the running legacy process or force a restart to
obtain it. No live service, role, credential, database rows, or strategy
changed during this follow-up.

## 23:04 Sydney accounting and full-duration follow-up
Public run 52483662735 failed after the last logged 556 common-input cycles,
139 active events, 38 matched Paper sides and two successful cooperative
restores. Both versions received the same XRP public quote failure. No
PUBLIC_SHADOW_ACCEPTANCE was printed; this is not a complete 240-minute test.
A different branch now runs 52517095832, with one bounded retry for a verified
temporary 100500/system-busy, timeout or supported HTTP 5xx only inside the
unchanged 15-second sampling frame and original total/frame request budgets.
Rate/circuit-breaker/unknown codes, missing data, insufficient all-12 coverage,
or breached cadence still fail. No stale-price substitution, dropped frames,
or relaxed Paper TTL. 10 offline quote tests passed.

The latest 22:39 monitor reported 122 HISTORY_ACCOUNTING_MISMATCH WAIT log
events, not unique orders, and could not perform a DB SELECT. The approved
23:04 read of operational audit current timestamp 22:44:21 Sydney covers a
different bounded sample with 7 HISTORY_ACCOUNTING_MISMATCH events; do not
treat the count change as a verified recovery. Feedback-health records=197,
pending=78, healthy flag true; pending includes non-final positions, not 78
accounting anomalies. No current individual order/fill evidence available.
Historic approved audit from 12:37 Sydney demonstrates seven exact V2 proofs
where displayed price arithmetic differs but quote amounts reconcile within
0.0001; one non-comparable external closure correctly remains rejected.

Reviewed V2 accounting only accepts one fill per leg; candidate V3 handles
multiple bounded rows of the same exact entry and exit native orders, requires
all quantities, side, symbol, position, time and quote amount consistency,
rejects normalized duplicate fill fingerprints, validates unique fill IDs
if returned, keeps 0.0001 realized/net/fee tolerances unchanged. No inference
of completeness from missing fills or unseen pagination; full exact total
quantity is required. Existing single-fill V2 behavior is preserved.
New V3 proofs cannot automatically overlay historical review rows, and worker
evidence captures all fill rows rather than truncating. Existing worker
request budget, near-due position exclusion, rate limits and no-order lock
remain unchanged. Eleven offline synthetic tests and four reviewed-source
integration tests (including all seven original audited real single fills,
one noncomparable rejection) passed locally. The worker source, exact current
deployed code and current individual fill evidence remain unverified. Thus
the new candidate is not proof of cause or cure of latest 122 log events.

No live API orders, DB writes, code deployment, credential changes or
learning-result changes have been made. CI only uses synthetic test data;
approved private audit records are not uploaded to GitHub. All previously
identified first-legacy-export, consumer boundary, Paper, service and
zero-new-miss conditions remain mandatory.
