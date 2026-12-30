# QueueLab

**[Live interactive demo](https://bsse23-060.github.io/queuelab/)** · [GitHub repository](https://github.com/bsse23-060/queuelab/)

**A durable background-job queue and time-travel observability console.** Python standard library · SQLite WAL · Vanilla JS · Offline playback

![QueueLab desktop console](assets/console.png)

When a worker crashes after claiming a task, how can another worker recover it without letting the original worker overwrite its result? QueueLab makes this reliability problem observable using a real local queue and deterministic audit replay.

## What to explore

Open [index.html](index.html) in a browser (or the linked GitHub Pages demo). The static console reconstructs queue state from 22 recorded SQLite transaction events, rather than simulating random workloads. Scrub backward, play, select a job, filter the log and export visible event evidence. No backend is needed to view the recorded trace; it does not execute jobs or contact remote services.

- Four synthetic jobs: successful digest, transient retry, permanent failure and an abandoned lease.
- Durable enqueue with unique idempotency key; conflicting task reuse is rejected.
- Atomic FIFO-like claim (available time then ID); independent worker connections contend for the same write lock.
- Expired leases are reaped on claim; stale attempts cannot finish or renew another claim.
- Explicit lease renewal extends a valid claim without shortening its deadline or consuming another attempt; the audit trace demonstrates renewal.
- Exponential retry delay (1, 2, 4… capped at 60 seconds), bounded attempts, dead-letter state.
- JSON audit snapshots written in the transaction with each state mutation.

### Three-minute reliability casebook

Choose the five landmarks to inspect the exact transaction and the affected job: duplicate enqueue, retry backoff, renewal, an expired worker lease, and dead letter. The live explanation follows the current event and the sequence-number buttons rewind to a precise transaction (including same-second transitions). Enable **Selected job only** before exporting to obtain just that job's visible audit prefix.

The [Amazon SQS visibility timeout](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-visibility-timeout.html) is a production parallel for reclaiming abandoned work and extending a processing deadline; this local SQLite implementation is not SQS and neither its lease nor attempt fence makes external side effects exactly-once.

## Run the actual queue

Requires Python 3.12 or newer; no package installation. Work within the repository directory. All tasks are local fixed synthetic operations; no external requests, system commands, or arbitrary code. Use a database file, never :memory: (each operation has its own connection). Keys and worker names are bounded UTF-8 text, payloads are capped at 4,096 encoded characters, results at 65,536, and errors at 4,096 characters. Invalid or overflowing scheduling inputs fail with a descriptive error before a queue mutation. Python API payloads and results use JSON-native types (string object keys, lists rather than tuples, finite numbers, at most 64 nested levels), and malformed claim handles cannot match the attempt fence.

```bash
python queue_lab.py --db demo.db enqueue example-1 digest '{"text":"hello"}'
python queue_lab.py --db demo.db work --owner worker-A
python queue_lab.py --db demo.db jobs
python queue_lab.py --db demo.db events
```

For a transient failure:

```bash
python queue_lab.py --db demo.db enqueue example-2 flaky '{"failures":2}'
python queue_lab.py --db demo.db work --owner worker-A --watch
```

Press Ctrl+C to stop watching. Run a second worker using another terminal and the same on-disk DB, with a distinct owner. The default lease is 10 seconds. Repeated enqueue using the exact key, kind, JSON payload and attempt budget returns the original ID (delay is scheduling metadata, not part of identity). Reusing the key with another task is rejected. All times are integer seconds; a lease expires at its deadline, not just afterward.

| Operation | Effect |
|---|---|
| digest | SHA-256 of canonical payload JSON |
| flaky | Fails the first requested number of attempts, then computes a digest |
| reject | Always fails and reaches dead letter after its attempt budget |

The CLI is the live backend. To regenerate the static demo and verify it:

```bash
python generate_replay.py
python -m unittest discover -s tests -v
python -m http.server 8000 --bind 127.0.0.1
```

Open http://127.0.0.1:8000. The static site is also file:// compatible. Demo traces use a synthetic injected clock so regeneration is byte-stable.

## Architecture

```mermaid
flowchart LR
    CLI --> Q[Queue service]
    W1[Worker A] --> Q
    W2[Worker B] --> Q
    Q -->|BEGIN IMMEDIATE| DB[(SQLite jobs + audit)]
    DB --> GEN[Trace generator]
    GEN --> JS[replay.js]
    JS --> UI[Timeline + inspector]
```

See [architecture notes](docs/architecture.md) for invariants and tradeoffs.

## Verified checks

- 21 unittest cases (including rollback on audit-write failure and invalid/overflowing API/CLI inputs): including 12 simultaneous claims for one job, 10 competing duplicate enqueues, lease fencing even for identical worker IDs, replay stability and restart persistence.
- Actual browser smoke passed in Chromium on desktop and mobile: playback, stepping, filtering, inspector, export, mobile width and zero external requests. Screenshots are from the running demo.
- GitHub Actions runs unittest, verifies the regenerated trace matches the committed source, and runs the browser smoke test.

Optional browser test: install Playwright with `python -m pip install playwright`, install its Chromium via `python -m playwright install chromium`, then `python tests/browser_smoke.py`. Set `CHROMIUM_PATH` for an already installed Chromium. Screenshots are refreshed only when `CAPTURE=1` is set.

## Boundaries

This is an engineering learning lab, not a production broker. SQLite allows one writer at a time; use an on-disk local filesystem. The Python API supports explicit heartbeat renewal with queue.renew(claim, lease=30) between long work steps. The built-in CLI worker does not run an automatic heartbeat; quick synthetic tasks avoid this need. Crashed jobs are lazily recovered on the next claim. There is no external-side-effect exactly-once guarantee, authorization layer, clock-rollback defense, distributed clock agreement or audit retention policy. Do not store credentials or confidential payloads: audit snapshots intentionally include job data.

## Provenance

AI-assisted original portfolio prototype. Synthetic workload and audit records were created for this project, with no private data or third-party design assets. The original UI takes broad inspiration from transaction log and queue observability consoles, not their branded visuals. Read and modify the implementation yourself before describing individual contributions in a CV or interview. Technical references: [SQLite transaction semantics](https://sqlite.org/lang_transaction.html), [SQLite WAL](https://sqlite.org/wal.html), [Python sqlite3](https://docs.python.org/3/library/sqlite3.html).

### Replay your own local queue

Run `python queue_lab.py --db queue.db events > audit.json` once your local jobs have run. In the browser choose **Load local queue events JSON** to replay that actual local database log. No backend or external upload is required. Snapshots and job-state transitions are validated before the current replay is replaced; malformed, out-of-order and impossible histories are rejected. This checks queue invariants (including retry backoff, lease ownership and deadline, attempt fencing and immutable task data), not the authenticity of a log. The browser supports up to 2 MB, 2,000 events and 100 jobs, and renders elapsed time relative to the first event (exports retain original timestamps). Use synthetic/authorized data, because queue payloads and results are included in the local file.

The inspector displays the stored payload and result JSON as text, without converting numbers to browser floating point. Long integer IDs retain every digit. “No result committed” means the database has no result; a displayed `null` means the job succeeded with JSON null.
