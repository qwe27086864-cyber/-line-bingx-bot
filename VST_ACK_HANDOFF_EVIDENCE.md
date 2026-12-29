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
