# Reliability decisions

## Job transitions

```text
                     successful finish
 ready -- claim --> running ------------> succeeded
                       |
                       | failure or expired lease
                       v
               ready (backoff) OR dead (budget exhausted)
```

State transitions and audit rows share a transaction. On exceptions the transaction rolls back. Claim first reaps expired leases, then selects one eligible ready job ordered by availability and ID. BEGIN IMMEDIATE obtains a reserved write transaction before making these decisions, which removes a read-then-write race between workers. WAL permits independent reads while a writer commits. An index supports the ready selection. Expiry scans remain intentionally simple.

## Invariants

- Each idempotency key maps to one job. The key is retained for the lifetime of the database.
- Attempts increment exactly once per successful claim, never on reaping.
- Completion validates ID, owner's name, attempt epoch, running state and unexpired deadline inside a write transaction. A repeated owner name cannot bypass attempt fencing.
- Renewal uses the same fence and transaction as completion. It extends the deadline to the maximum of the existing deadline and current time plus requested duration, records a renewal only on extension, and rejects expired attempts.
- At most one claim is valid for a job at a time. At-least-once execution is still possible because an earlier worker may execute after lease expiry; only its commit is fenced. Real side effects would need idempotent consumers or an outbox.
- The retry delay is measured from failure/reaping, not from start. The final exhausted attempt transitions to dead. Dead jobs are retained for diagnosis rather than silently discarded.
- Event sequence is the authoritative ordering; timestamps may coincide. The timeline uses elapsed seconds, so same-second transitions are represented in the event log and inspector, not necessarily as visible-duration bars.

## Trace generation

The generator creates a fresh temporary database, injects a deterministic integer clock, calls the real queue methods, and exports event rows including post-transaction job snapshots. The browser simply folds the event prefix by job ID; no simulation or backend requests occur. The trace clock starts at zero, unlike the live CLI's epoch seconds.

## Deliberate limits

A file-backed database with bounded SQLite lock waiting is appropriate for one host and short jobs. The API rejects :memory: and empty paths; do not use network-shared disks with this connection-per-operation architecture. Long jobs need an automatic heartbeat loop around the explicit renewal API, robust clock handling, graceful shutdown, retry classifications, dead-letter redrive and operational metrics. These are intentionally outside the example; the queue does not claim production readiness. Payload serialization is canonical JSON for the demonstrated inputs, not RFC 8785 canonicalization. Only fixed digest, flaky and reject operations are accepted. No network or shell execution.
