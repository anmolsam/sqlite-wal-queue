# sqlite-wal-queue

A durable job queue for Python 3.10+ on a single host. Producers and workers share
one SQLite file. There is no broker to run and no third-party runtime dependency.

- Claim work by priority and insertion order, with delayed delivery and per-queue deduplication.
- Recover crashed workers with expiring leases, retry with jitter, and inspect dead letters.
- Run concurrent Python handlers, optionally in time-limited child processes.
- Inspect the same queue from Python, a JSON CLI, or a read-only MCP client.

## Start here

Install from a checkout with `python -m pip install .`. This example queues a job,
claims it, and stores the result. Running it twice keeps a single job.

```python
from sqlite_wal_queue import SQLiteQueue

with SQLiteQueue("jobs.db") as q:
    job_id = q.enqueue(
        {"numbers": [3, 5, 8]},
        queue="reports",
        priority=5,
        idempotency_key="report-42",
        tags={"kind": "sum"},
    )
    job = q.claim("worker-1", queue="reports", lease_s=30)
    if job is not None:
        total = sum(job.payload["numbers"])
        if not q.ack(job.id, "worker-1", result=total, lease_token=job.lease_token):
            raise RuntimeError("lease lost")
    print(q.get(job_id))
    print(q.stats("reports"))
```

Read the stored result with `sqlite-wal-queue --db jobs.db inspect 1` on a fresh
database. Both `sqlite-wal-queue` and `python -m sqlite_wal_queue` use the same CLI.

## Delivery and ownership

Delivery is **at least once**. A process can fail after performing a side effect
and before acknowledging it. Pass a stable business key or job ID to downstream
systems that support idempotency. An enqueue key only deduplicates insertion.

| Current state | Action | Next state |
| --- | --- | --- |
| `pending` and due | Claim, increment attempts | `leased` |
| `leased` and unexpired | Owner acknowledges | `succeeded` |
| `leased` with attempts left | Owner rejects or reaper recovers | `pending` |
| `leased` on final attempt | Owner rejects or reaper recovers | `dlq` |
| `pending` or `leased` | Cancel | `cancelled` |
| `dlq` | Requeue and reset attempts | `pending` |

Leased jobs belong to a worker until the exclusive `lease_until` deadline. Use a
unique worker ID per running worker. **Pass the returned `lease_token` to every
manual heartbeat, ack and nack** to guard against a previous attempt finishing
after the same worker ID has reclaimed the job. Without a token, ownership checks
use the current worker ID, state and deadline. All three methods return `False`
when ownership is lost. An expired job stays leased until reaped. The worker
reaps automatically. Manual consumers should periodically call
`q.reap_expired_leases()` or schedule the CLI `reap` command themselves.

## Python API

`Queue` is an alias for `SQLiteQueue`. Use a context manager or call `close()`.
A queue instance serializes access to its connection across threads. Open a
separate instance in each process. The default lock wait is 5,000 milliseconds.
Use `SQLiteQueue(path, busy_timeout_ms=10000)` to change it. Lock timeouts raise
`sqlite3.OperationalError`.

### Enqueue and schedule

`enqueue(payload, *, queue="default", priority=0, delay_s=0, run_at=None,
max_attempts=3, idempotency_key=None, tags=None)` returns an integer ID. IDs are
never reused after deletion. Payloads and results must be JSON serializable with
string object keys and finite numbers. Tags accept a JSON object or a list of strings.

- Higher integer priorities run first. Ties use ascending job ID, even for retries.
- Use `delay_s` for relative seconds or `run_at` for a nonnegative Unix timestamp
  or timezone-aware `datetime`. All reported times are Unix seconds. Scheduling
  and lease expiry use the host wall clock.
- A nonempty idempotency key is unique within its queue for the entire lifetime of
  the row, including completed, cancelled and dead-lettered jobs. A duplicate
  returns the original ID and leaves the job untouched. Deletion releases the key.

`enqueue_batch` accepts an iterable of payloads with common options. For per-item
options and idempotency keys, pass `JobSpec` objects. Each spec defines all its
own options. A plain dictionary is always a payload. The whole batch commits or
rolls back together. Returned IDs follow input order, including duplicates.

```python
from sqlite_wal_queue import JobSpec, Queue

with Queue("jobs.db") as q:
    ids = q.enqueue_batch(
        [
            JobSpec({"part": 1}, queue="imports", idempotency_key="part-1"),
            JobSpec({"part": 2}, queue="imports", priority=10, delay_s=60),
        ]
    )
    more_ids = q.enqueue_batch([{"part": 3}, {"part": 4}], queue="imports")
```

### Leases and recovery

| Method | Behavior |
| --- | --- |
| `claim(worker_id, queue="default", lease_s=30)` | Return a leased `Job` snapshot or `None`. |
| `claim_batch(worker_id, limit=1, queue="default", lease_s=30)` | Atomically lease up to `limit` ready jobs in claim order. |
| `heartbeat(job_id, worker_id, extend_s, lease_token=...)` | Guarantee at least `extend_s` more seconds without shortening an existing lease. |
| `ack(job_id, worker_id, result=None, lease_token=...)` | Store a result and clear the lease and last error. |
| `nack(job_id, worker_id, error="", backoff_s=None, lease_token=...)` | Record a failure and retry or move to the DLQ. Use `backoff_s=0` for immediate retry. |
| `reap_expired_leases(queue=None, limit=None)` | Reclaim the oldest expired leases first. Retry immediately or move to the DLQ. Return the number recovered. |
| `requeue_dlq(job_id=None, queue=None, delay_s=0)` | Reset attempts and error on one or all matching dead letters. Return the count. |
| `purge_dlq(queue=None, older_than_s=0)` | Permanently delete matching dead letters and return the count. |

A claim consumes one attempt. The default retry delay is uniform between half
and all of `min(300, 2 ** (attempts - 1))` seconds. A final failed attempt goes
straight to the DLQ. Requeueing retains the ID, payload, key, priority and tags.

### Inspection and retention

- `get(job_id)` returns a `Job` snapshot or `None`.
- `list_jobs(state=None, queue=None, limit=100)` returns newest first.
- `stats(queue=None)` counts every state and the total. `ready` and `scheduled`
  partition `pending`. `expired` is a subset of `leased`. These counts are a snapshot.
- `cancel(job_id)` returns whether cancellation succeeded. It invalidates a live
  lease but cannot undo a handler's external effects.
- `prune(older_than_s, queue=None)` deletes only succeeded and cancelled jobs at
  least that many seconds past `finished_at`. It returns the count. DLQ retention
  is controlled separately by `purge_dlq`.

## Workers

Save a synchronous, importable handler in `tasks.py`. It receives a `Job` and
returns a JSON result. Raise an exception to trigger retries.

```python
from sqlite_wal_queue import Job


def total(job: Job) -> int:
    return sum(job.payload["numbers"])
```

From the directory containing that module, exercise a complete worker run.

```sh
python -m sqlite_wal_queue --db work.db enqueue '{"numbers":[2,3]}' --queue sums
python -m sqlite_wal_queue --db work.db worker tasks:total --queue sums --once
python -m sqlite_wal_queue --db work.db inspect 1
```

The same worker is available in Python.

```python
from sqlite_wal_queue import Queue, Worker
from tasks import total

if __name__ == "__main__":
    with Queue("work.db") as q:
        worker = Worker(q, total, queue_name="sums", concurrency=4, lease_s=30)
        print(worker.run())
```

- The default worker uses one thread. Set `concurrency` for parallel handlers.
  The coordinator renews leases every third of a lease period and periodically
  reaps abandoned work in its queue. Choose a lease longer than expected database
  contention and scheduling pauses. Use `poll_interval_s` to tune idle polling.
- `run()` polls continuously. `run_once()` or `run(once=True)` drains at most one
  batch, even if the queue is empty. `run(max_jobs=10)` waits for ten attempts,
  including retries. `stop()` stops new claims and drains active work.
- In the main thread, `run()` explicitly installs SIGINT and SIGTERM handlers,
  including when the process inherited ignored signals. Prior handlers are restored
  on exit. Embedded hosts can pass `install_signal_handlers=False` and call `stop()`.
- Set `timeout_s` for a separate spawned process per job. Use an importable,
  picklable top-level handler and guard script startup as shown above. Budget for
  interpreter startup and result transfer. A timed-out process is killed and joined
  before the attempt fails. The child also watches for supervisor death. External
  actions and descendant processes may outlive it. Without a timeout, shutdown
  waits for all threads to finish.
- `WorkerStats` reports `claimed`, `succeeded`, `failed`, `timed_out`, `lost_leases`
  and `reaped`. Failures count accepted negative acknowledgements. Timeouts are
  also counted separately. Handler failures store the exception type only. Keep
  handler logs on stderr when consuming CLI stdout as JSON.

## Operator CLI

The default file is `jobs.db`. Pass `--db FILE` before or after the subcommand.
Commands write JSON to stdout and errors to stderr. Exit status 1 indicates an
operational failure or missing job, and 2 indicates invalid input. A worker
reports handler failures in its counters.

```sh
sqlite-wal-queue enqueue '{"part":1}' --queue imports --priority 10 --idempotency-key part-1
sqlite-wal-queue enqueue --payload '{"part":2}' --queue imports --delay-s 60 --tags '["daily"]'
sqlite-wal-queue stats --queue imports
sqlite-wal-queue list --state pending --limit 20
sqlite-wal-queue inspect 1
sqlite-wal-queue cancel 2
sqlite-wal-queue reap --limit 100
sqlite-wal-queue dlq-requeue 1
sqlite-wal-queue dlq-requeue --all --queue imports
sqlite-wal-queue prune --older-than-s 604800
sqlite-wal-queue dlq-purge --queue imports --older-than-s 2592000
```

For sensitive payloads, use `enqueue -` to read JSON from stdin. `inspect` includes
job data. `list` omits it unless passed `--include-data`. Lease tokens are always
omitted from these interfaces.

## Read-only MCP

Run `sqlite-wal-queue --db jobs.db mcp` against an existing, initialized queue.
The server uses [MCP stdio](https://modelcontextprotocol.io/specification/2025-11-25/basic/transports)
with one UTF-8 JSON-RPC 2.0 message per line, up to 1 MiB per request. It supports
initialization, ping, tool discovery and calls. EOF ends the session.

| Tool | Arguments |
| --- | --- |
| `queue_stats` | Optional `queue` |
| `list_jobs` | Optional `queue`, `state`, and `limit` from 1 to 200 |
| `get_job` | Required positive integer `job_id` |

Example client configuration, using a path relative to the server's working directory.

```json
{
  "mcpServers": {
    "jobs": {
      "command": "sqlite-wal-queue",
      "args": ["--db", "jobs.db", "mcp"]
    }
  }
}
```

The server opens SQLite with `mode=ro` and `query_only=ON`. It cannot create or
migrate a queue. SQLite can still require access to WAL sidecar files. By default,
only operational fields such as ID, queue name, state, times and attempt counts
are returned. Starting the server with `--include-data` also exposes payloads,
results, tags, errors, worker IDs and idempotency keys to the client. Use this
option only with trusted clients. A tool request cannot opt itself in.

## Operational limits

- Use a dedicated file on a local filesystem. [SQLite WAL](https://sqlite.org/wal.html)
  supports concurrent readers and a single writer. Keep the database and its
  `-wal` and `-shm` sidecars together. Use SQLite's backup API for live backups.
  Use SQLite 3.51.3 or newer, or a build with the
  [WAL-reset fix](https://sqlite.org/wal.html#the_wal_reset_bug) backported for
  concurrent workloads. Check your runtime with
  `python -c "import sqlite3; print(sqlite3.sqlite_version)"`.
- Each mutation uses `BEGIN IMMEDIATE` and takes its timestamp after acquiring the
  write lock. WAL with [synchronous=NORMAL](https://sqlite.org/pragma.html#pragma_synchronous)
  preserves commits across application crashes. An OS crash or power loss may
  roll back recent commits. Plan for replay.
- Restrict filesystem access to the database directory. Payloads, results, tags,
  manual error messages and keys are stored as plaintext. Deletion is a retention
  operation and does not guarantee secure erasure.
- Writable opens migrate older schemas transactionally using SQLite's
  `application_id` and `user_version`. Back up before upgrades. Unrecognized files
  and future schema versions raise `SchemaError`.

## Development

```sh
python3.13 -m venv .venv
.venv/bin/python -m pip install -e '.[dev]'
.venv/bin/pytest -q
.venv/bin/ruff check .
.venv/bin/ruff format --check .
.venv/bin/mypy --strict src tests
```

[MIT license](LICENSE)
