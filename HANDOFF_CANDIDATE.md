# VST credential handoff candidate (2026-12-29)

**NOT production-ready.** This branch is based on the exact deployed Paper
commit 3cbc409ddcf48c6be958e2ccda4c71fd66a732d6. The three recorder source
files are byte-identical to Market's deployed commit
568422fdb23a68ff21fb580dfe93f4316142bf7e.

New files only: handoff_safety.py, recorder_handoff_v1.py,
paper_handoff_v1.py, test_handoff_safety.py. Existing business logic,
thresholds, and repository files are unchanged.

Offline commands: python3 recorder_handoff_v1.py check;
python3 paper_handoff_v1.py check; python3 -m unittest -v test_handoff_safety.py.
Tests use a mocked database; validate the PostgreSQL SQL/transaction/lock
semantics and throughput on an isolated database clone before any deploy.
No credentials, private APIs or real orders are needed for offline tests.

## Candidate protections
- Restore using durable contiguous follow-up snapshots, not legacy cursor.
  Reject malformed, overdue/incomplete or gapped observations instead of
  inventing market prices. Old stale rows are not converted into outcomes.
- Market persists an event before treating it as captured. Settlement and
  its outcome are one transaction; finalized IDs cannot be overwritten.
  Graceful SIGTERM flushes active snapshots if the process has time to drain.
- Dedicated session advisory locks fence cooperating writers. The legacy
  running processes do not take these locks; first migration therefore
  requires a verified legacy writer drain, in-memory/durable ID reconciliation
  and a separate acknowledged cutover. The candidate refuses to start
  without explicit verified legacy identity and drain flags.
- Paper captures still-fresh events only, keeps the configured TTL and
  existing entry/exit/candidate/learning functions, and separates discovery
  into its own leased session. Discovery and its additive completion ledger
  are atomic. The first completion seed requires a confirmed V5C-complete
  log and matching base run ID; base finished_at alone is not sufficient.
- No bypass of application readiness. The candidate opens the HTTP port
  only after obtaining writer ownership and running real startup checks.
  It does not implement provider-side hot handoff with a non-cooperating
  legacy process.

## Mandatory gates (not yet passed)
1. Create an isolated disposable PostgreSQL clone with representative data;
   run full migration/rollback, process kill, duplicate writer, resumed
   cursor, ledger and actual discovery/capture concurrency tests. Verify
   original table identities and result hashes, runtime and memory limits.
2. Compare exact Market live active event IDs and durable checkpoint IDs,
   resolve unmatched events; a count mismatch is not proof of lost data.
   The current old process does not export its complete in-memory set or
   support a durable graceful checkpoint. Do not force-stop it to guess.
   Never fabricate missing snapshots or mark stale rows settled.
3. Verify Paper discovery isn't running, its latest full V5C completion,
   current freshness distribution and the checkpoint seed. Identify the
   actual old-role client IP from service-side evidence. No passwords in
   this repo.
4. Only with a proven loss-safe orchestration, deploy one at a time, observe
   fresh signal age, account for all eligible signals and active IDs, confirm
   runtime database session_user, actual discovery completion and VST health.
   Do not revoke original credentials until every service and cron is
   verified and the old credential has no remaining sessions or dependencies.

Current state: offline tests only; no production services, database
records/schema or learning results were modified. Do not deploy just
because the local test suite passes.

## 2026-12-29 — real local PostgreSQL integration checkpoint

PostgreSQL 16.2 (loopback only, separate synthetic test schema, no production DSN),
psycopg 3.3.11. 6 integration tests and 23 unit tests passed. The integration
suite extracts actual patched Market save/finish functions and invokes unchanged
Paper V4C/V5C learning functions. Synthetic evidence only (94 qualified synthetic
outcomes in discovery; 0 live candidates; 13 test memory rows, not production).
A deliberately interrupted learning batch rolls back together with its checkpoint.
Capture commits on a separate connection while a real discovery transaction is open.
The original freshness limit and evidence gate are intact.

A real regression was found and fixed: ordinary PostgreSQL users may not see
another role's client_addr. Missing client addresses now conservatively block
handoff. This avoids mistaking a hidden old session for a drained service.
The first test failed before that fix; subsequent 6 real tests passed.

Production status: READ ONLY check 2026-12-29 04:38:34 UTC: last Market event
04:37:57, last Paper capture 04:37:58, last Paper outcome 04:38:34; three old
database-role sessions remained. No production deploy or credential revocation.
Need provider GitHub write authorization; verify exactly which legacy writers
remain; lossless first legacy drain, complete identity-based checkpoint reconciliation,
verified seed, production-size lock/load tests and staged acceptance before any
revocation. The isolated fixtures are not evidence of production throughput or
zero missed/expired signals and must never be imported into production.

Reproduce on a dedicated disposable local PostgreSQL server listening only on
127.0.0.1:55437, initialized with the handoff_test_admin local test-only superuser.
Do not configure the script with a production URL. Run using psycopg 3.3.11:
python -m unittest -v test_handoff_safety.py
python test_handoff_postgres.py
The integration script creates a new isolated synthetic schema on each run in
the local test instance; do not run it on a shared/production server. No external
network market requests are used. Test server stopped at the conclusion.

## Cooperative exact checkpoint revision
The Market candidate now requires a single-use transactional DRAINED manifest,
including exact active IDs and durable payload hashes, scanner price history,
cooldowns and deduplication keys, rotation, cached observations, recent rings,
in-memory pattern counters and random state. A RUNNING flag is committed before
readiness, preventing a killed writer from reusing the old clean snapshot. Missing,
tampered, stale, ambiguous, or already-consumed checkpoints block startup. First
resumed quote and due observations are checked before the HTTP server starts.
Graceful stop wakes the ordinary poll wait, then saves active rows and the seal
in one transaction. No retrospective observation is invented.

The initial live legacy process lacks a cooperative export. The manifest revision
does not authorize seeding it from database rows, counts, credentials, or an
operator flag. Only the actual writer's complete runtime state can seal it.
Even for cooperating versions, a sampled quote timestamp is not proof of full
exchange tick coverage, and provider rolling orchestration/downtime must be
separately proven. A failed/dirty handoff requires reconciliation; do not simply
delete the marker or regenerate a supposedly clean manifest.

Isolated tests exercise missing/dirty/modified/stale seals, unmatched IDs,
transactional rollback, representative active/history volume and full launcher
restart. These are synthetic tests, not approval for production deployment.

## Bounded public-quote dual-version rehearsal
A separate GitHub-hosted job exercises the existing recorder logic and candidate
with one shared public quote tape and identical clock, a limited 12-symbol test
universe, strict bounded request budget and unchanged Paper signal TTL. The
candidate writes exclusively to disposable localhost PostgreSQL; the baseline
uses memory, with no production credentials, private endpoints or orders.
The actual cooperative state seal and restart is exercised mid-sample, followed
by exact active/state comparison and Paper side coverage. Public feed denial,
rate limits, cadence failure, no eligible events, or any discrepancy is a failed
or inconclusive rehearsal, not permission to deploy. This is not a full-market
or four-hour outcome study and cannot attest to unexported legacy process
memory. The original production deployment is not changed.
