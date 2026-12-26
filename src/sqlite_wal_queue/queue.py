"""A single-host, transactional SQLite WAL queue."""

from __future__ import annotations

import json
import os
import random
import sqlite3
import threading
import time
import uuid
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from types import TracebackType

from .models import STATES, Job, JobSpec, Tags, _encode, _integer, _name, _number

_APPLICATION_ID = 0x53575131  # SWQ1
_MIGRATIONS = (
    (
        """
        CREATE TABLE jobs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            queue TEXT NOT NULL,
            payload TEXT NOT NULL,
            priority INTEGER NOT NULL,
            state TEXT NOT NULL DEFAULT 'pending'
                CHECK (state IN ('pending', 'leased', 'succeeded', 'dlq', 'cancelled')),
            run_at REAL NOT NULL,
            attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts BETWEEN 0 AND max_attempts),
            max_attempts INTEGER NOT NULL CHECK (max_attempts > 0),
            idempotency_key TEXT,
            worker_id TEXT,
            lease_until REAL,
            lease_token TEXT,
            result TEXT,
            last_error TEXT,
            created_at REAL NOT NULL,
            updated_at REAL NOT NULL,
            finished_at REAL,
            CHECK (
                (state = 'leased' AND worker_id IS NOT NULL AND lease_until IS NOT NULL
                    AND lease_token IS NOT NULL) OR
                (state <> 'leased' AND worker_id IS NULL AND lease_until IS NULL
                    AND lease_token IS NULL)
            ),
            CHECK ((state IN ('pending', 'leased')) = (finished_at IS NULL)),
            CHECK (state <> 'pending' OR attempts < max_attempts)
        )
        """,
        "CREATE UNIQUE INDEX jobs_dedup ON jobs(queue, idempotency_key) "
        "WHERE idempotency_key IS NOT NULL",
        "CREATE INDEX jobs_claim ON jobs(queue, priority DESC, id, run_at) WHERE state='pending'",
        "CREATE INDEX jobs_expiry ON jobs(lease_until) WHERE state='leased'",
        "CREATE INDEX jobs_lease ON jobs(lease_token) WHERE state='leased'",
        "CREATE INDEX jobs_queue_state ON jobs(queue, state, id)",
        "CREATE INDEX jobs_state ON jobs(state, id)",
        "CREATE INDEX jobs_finished ON jobs(finished_at) WHERE finished_at IS NOT NULL",
    ),
    (
        "ALTER TABLE jobs ADD COLUMN tags TEXT NOT NULL DEFAULT '{}'",
        "CREATE INDEX jobs_schedule ON jobs(queue, run_at) WHERE state='pending'",
    ),
)
SCHEMA_VERSION = len(_MIGRATIONS)


class SchemaError(RuntimeError):
    """The database does not belong to this queue or needs a different schema version."""


def _version(db: sqlite3.Connection) -> int:
    application_id = db.execute("PRAGMA application_id").fetchone()[0]
    version = int(db.execute("PRAGMA user_version").fetchone()[0])
    if (
        application_id == 0
        and version == 0
        and db.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone() is None
    ):
        return 0
    if application_id != _APPLICATION_ID or not 1 <= version <= SCHEMA_VERSION:
        raise SchemaError("unrecognized database or unsupported queue schema version")
    return version


def _enable_wal(db: sqlite3.Connection, timeout_ms: int) -> None:
    # SQLite can skip its busy handler when two initial connections both switch to WAL.
    deadline = time.monotonic() + timeout_ms / 1000
    while True:
        try:
            mode = db.execute("PRAGMA journal_mode=WAL").fetchone()[0]
            break
        except sqlite3.OperationalError as exc:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or "locked" not in str(exc):
                raise
            time.sleep(min(0.01, remaining))
    if mode != "wal":
        raise SchemaError("the database must support WAL mode")


def _job(row: sqlite3.Row) -> Job:
    values = dict(row)
    for key in ("payload", "tags", "result"):
        if values[key] is not None:
            values[key] = json.loads(values[key])
    return Job(**values)


def _prepare(spec: JobSpec) -> tuple[str, str, int, float, float | None, int, str | None, str]:
    queue = _name(spec.queue, "queue")
    priority = _integer(spec.priority, "priority", minimum=-(2**63))
    max_attempts = _integer(spec.max_attempts, "max_attempts")
    delay = _number(spec.delay_s, "delay_s")
    run_at = spec.run_at
    if run_at is not None:
        if delay:
            raise ValueError("set either delay_s or run_at")
        if isinstance(run_at, datetime):
            if run_at.utcoffset() is None:
                raise ValueError("run_at requires a timezone-aware datetime")
            run_at = run_at.timestamp()
        run_at = _number(run_at, "run_at")
    if spec.idempotency_key is not None:
        _name(spec.idempotency_key, "idempotency_key")
    tags = spec.tags if spec.tags is not None else {}
    if not isinstance(tags, dict) and not (
        isinstance(tags, list) and all(isinstance(tag, str) for tag in tags)
    ):
        raise ValueError("tags must be a JSON object or list of strings")
    return (
        queue,
        _encode(spec.payload),
        priority,
        delay,
        run_at,
        max_attempts,
        spec.idempotency_key,
        _encode(tags),
    )


def _backoff(attempt: int) -> float:
    ceiling = min(300, 2 ** min(attempt - 1, 9))
    return random.uniform(ceiling / 2, ceiling)


class SQLiteQueue:
    """Share an instance between threads. Open a separate instance in each process."""

    def __init__(
        self,
        path: str | os.PathLike[str],
        *,
        busy_timeout_ms: int = 5000,
        read_only: bool = False,
        clock: Callable[[], float] = time.time,
    ) -> None:
        _integer(busy_timeout_ms, "busy_timeout_ms", minimum=0, maximum=2**31 - 1)
        if not os.fspath(path) or os.fspath(path) == ":memory:":
            raise ValueError("WAL requires a database file")
        self._lock = threading.Lock()
        self._clock = clock
        self._read_only = read_only
        self._pid = os.getpid()
        uri = Path(path).absolute().as_uri() + ("?mode=ro" if read_only else "?mode=rwc")
        self._db = sqlite3.connect(
            uri,
            uri=True,
            timeout=busy_timeout_ms / 1000,
            isolation_level=None,
            check_same_thread=False,
        )
        try:
            self._db.row_factory = sqlite3.Row
            self._db.execute(f"PRAGMA busy_timeout={busy_timeout_ms}")
            self._db.execute("PRAGMA trusted_schema=OFF")
            with self._transaction(write=False) as db:
                version = _version(db)
            if read_only:
                if version != SCHEMA_VERSION:
                    raise SchemaError("open the queue for writing to initialize or migrate it")
                self._db.execute("PRAGMA query_only=ON")
            else:
                _enable_wal(self._db, busy_timeout_ms)
                self._db.execute("PRAGMA synchronous=NORMAL")
                if version < SCHEMA_VERSION:
                    self._migrate()
        except BaseException:
            self._db.close()
            raise

    def _migrate(self) -> None:
        with self._transaction() as db:
            # Another process may have finished migrating while we waited for the lock.
            version = _version(db)
            if version == 0:
                db.execute(f"PRAGMA application_id={_APPLICATION_ID}")
            for number in range(version + 1, SCHEMA_VERSION + 1):
                for sql in _MIGRATIONS[number - 1]:
                    db.execute(sql)
                db.execute(f"PRAGMA user_version={number}")

    def _check_process(self) -> None:
        if os.getpid() != self._pid:
            raise RuntimeError("open a new queue connection in each process")

    def _require_writer(self) -> None:
        if self._read_only:
            raise sqlite3.OperationalError("queue is read-only")

    @contextmanager
    def _transaction(self, *, write: bool = True) -> Iterator[sqlite3.Connection]:
        self._check_process()
        if write:
            self._require_writer()
        with self._lock:
            self._db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            try:
                yield self._db
                self._db.execute("COMMIT")
            except BaseException:
                if self._db.in_transaction:
                    self._db.execute("ROLLBACK")
                raise

    def close(self) -> None:
        self._check_process()
        with self._lock:
            self._db.close()

    def __enter__(self) -> SQLiteQueue:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def enqueue(
        self,
        payload: object,
        *,
        queue: str = "default",
        priority: int = 0,
        delay_s: float = 0,
        run_at: float | datetime | None = None,
        max_attempts: int = 3,
        idempotency_key: str | None = None,
        tags: Tags | None = None,
    ) -> int:
        """Return the new ID or the existing ID for this queue and idempotency key."""
        spec = JobSpec(
            payload, queue, priority, delay_s, run_at, max_attempts, idempotency_key, tags
        )
        return self.enqueue_batch([spec])[0]

    def enqueue_batch(
        self,
        payloads: Iterable[object],
        *,
        queue: str = "default",
        priority: int = 0,
        delay_s: float = 0,
        run_at: float | datetime | None = None,
        max_attempts: int = 3,
        tags: Tags | None = None,
    ) -> list[int]:
        """Insert atomically in input order. JobSpec items carry their own options and keys."""
        items = [
            _prepare(
                item
                if isinstance(item, JobSpec)
                else JobSpec(item, queue, priority, delay_s, run_at, max_attempts, tags=tags)
            )
            for item in payloads
        ]
        ids: list[int] = []
        if not items:
            return ids
        with self._transaction() as db:
            now = self._clock()
            for name, payload, rank, delay, when, attempts, key, metadata in items:
                if key is not None:
                    existing = db.execute(
                        "SELECT id FROM jobs WHERE queue=? AND idempotency_key=?", (name, key)
                    ).fetchone()
                    if existing is not None:
                        ids.append(existing["id"])
                        continue
                cursor = db.execute(
                    """INSERT INTO jobs
                       (queue, payload, priority, run_at, max_attempts, idempotency_key, tags,
                        created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (
                        name,
                        payload,
                        rank,
                        now + delay if when is None else when,
                        attempts,
                        key,
                        metadata,
                        now,
                        now,
                    ),
                )
                assert cursor.lastrowid is not None
                ids.append(cursor.lastrowid)
        return ids

    def claim(
        self, worker_id: str, *, queue: str = "default", lease_s: float = 30
    ) -> Job | None:
        """Lease the highest-priority ready job. Ties use insertion order."""
        jobs = self.claim_batch(worker_id, queue=queue, lease_s=lease_s, limit=1)
        return jobs[0] if jobs else None

    def claim_batch(
        self, worker_id: str, *, queue: str = "default", lease_s: float = 30, limit: int = 1
    ) -> list[Job]:
        """Lease up to limit jobs in one transaction without relying on UPDATE RETURNING."""
        _name(worker_id, "worker_id")
        _name(queue, "queue")
        _integer(limit, "limit")
        duration = _number(lease_s, "lease_s", positive=True)
        # Avoid taking the write lock or scanning delayed jobs in priority order on idle polls.
        # The UPDATE below repeats the eligibility checks under the lock.
        self._require_writer()
        with self._transaction(write=False) as db:
            ready = db.execute(
                "SELECT 1 FROM jobs WHERE queue=? AND state='pending' AND run_at<=? LIMIT 1",
                (queue, self._clock()),
            ).fetchone()
            if ready is None:
                return []
        token = uuid.uuid4().hex
        with self._transaction() as db:
            now = self._clock()
            cursor = db.execute(
                """UPDATE jobs SET state='leased', worker_id=?, lease_token=?, lease_until=?,
                          attempts=attempts+1, updated_at=?
                   WHERE id IN (
                       SELECT id FROM jobs WHERE queue=? AND state='pending' AND run_at<=?
                       ORDER BY priority DESC, id LIMIT ?
                   )""",
                (worker_id, token, now + duration, now, queue, now, limit),
            )
            if cursor.rowcount == 0:
                return []
            rows = db.execute(
                """SELECT * FROM jobs WHERE state='leased' AND lease_token=?
                   ORDER BY priority DESC, id""",
                (token,),
            ).fetchall()
        return [_job(row) for row in rows]

    @staticmethod
    def _active(
        db: sqlite3.Connection, job_id: int, worker_id: str, token: str | None, now: float
    ) -> sqlite3.Row | None:
        _integer(job_id, "job_id")
        _name(worker_id, "worker_id")
        if token is not None:
            _name(token, "lease_token")
        active: sqlite3.Row | None = db.execute(
            """SELECT attempts, max_attempts FROM jobs
               WHERE id=? AND state='leased' AND worker_id=? AND lease_until>?
               AND (? IS NULL OR lease_token=?)""",
            (job_id, worker_id, now, token, token),
        ).fetchone()
        return active

    def heartbeat(
        self, job_id: int, worker_id: str, extend_s: float, *, lease_token: str | None = None
    ) -> bool:
        """Ensure the active lease lasts at least extend_s more seconds, without shortening it."""
        duration = _number(extend_s, "extend_s", positive=True)
        with self._transaction() as db:
            now = self._clock()
            if self._active(db, job_id, worker_id, lease_token, now) is None:
                return False
            db.execute(
                "UPDATE jobs SET lease_until=max(lease_until, ?), updated_at=? WHERE id=?",
                (now + duration, now, job_id),
            )
            return True

    def ack(
        self,
        job_id: int,
        worker_id: str,
        result: object = None,
        *,
        lease_token: str | None = None,
    ) -> bool:
        """Complete an active lease. Return False if ownership was lost."""
        encoded = _encode(result)
        with self._transaction() as db:
            now = self._clock()
            if self._active(db, job_id, worker_id, lease_token, now) is None:
                return False
            db.execute(
                """UPDATE jobs SET state='succeeded', result=?, last_error=NULL,
                          worker_id=NULL, lease_token=NULL, lease_until=NULL,
                          updated_at=?, finished_at=? WHERE id=?""",
                (encoded, now, now, job_id),
            )
            return True

    def nack(
        self,
        job_id: int,
        worker_id: str,
        error: str = "",
        backoff_s: float | None = None,
        *,
        lease_token: str | None = None,
    ) -> bool:
        """Retry with capped exponential jitter, or dead-letter the final attempt."""
        if not isinstance(error, str):
            raise ValueError("error must be a string")
        if backoff_s is not None:
            backoff_s = _number(backoff_s, "backoff_s")
        with self._transaction() as db:
            now = self._clock()
            row = self._active(db, job_id, worker_id, lease_token, now)
            if row is None:
                return False
            exhausted = row["attempts"] >= row["max_attempts"]
            delay = _backoff(row["attempts"]) if backoff_s is None else backoff_s
            db.execute(
                """UPDATE jobs SET state=?, last_error=?, run_at=?, updated_at=?, finished_at=?,
                          worker_id=NULL, lease_token=NULL, lease_until=NULL WHERE id=?""",
                (
                    "dlq" if exhausted else "pending",
                    error,
                    now if exhausted else now + delay,
                    now,
                    now if exhausted else None,
                    job_id,
                ),
            )
            return True

    def reap_expired_leases(self, *, queue: str | None = None, limit: int | None = None) -> int:
        """Make expired leases immediately retryable, or dead-letter exhausted ones."""
        if queue is not None:
            _name(queue, "queue")
        if limit is not None:
            _integer(limit, "limit")
        self._require_writer()
        with self._transaction(write=False) as db:
            expired = db.execute(
                """SELECT 1 FROM jobs INDEXED BY jobs_expiry WHERE state='leased' AND lease_until<=?
                   AND (? IS NULL OR queue=?) ORDER BY lease_until LIMIT 1""",
                (self._clock(), queue, queue),
            ).fetchone()
            if expired is None:
                return 0
        with self._transaction() as db:
            now = self._clock()
            return db.execute(
                """UPDATE jobs SET
                       state=CASE WHEN attempts >= max_attempts THEN 'dlq' ELSE 'pending' END,
                       finished_at=CASE WHEN attempts >= max_attempts THEN ? ELSE NULL END,
                       worker_id=NULL, lease_token=NULL, lease_until=NULL, last_error='lease expired',
                       updated_at=?, run_at=?
                   WHERE id IN (
                       SELECT id FROM jobs INDEXED BY jobs_expiry WHERE state='leased' AND lease_until<=?
                           AND (? IS NULL OR queue=?) ORDER BY lease_until, id LIMIT ?
                   )""",
                (now, now, now, now, queue, queue, -1 if limit is None else limit),
            ).rowcount

    def requeue_dlq(
        self, job_id: int | None = None, *, queue: str | None = None, delay_s: float = 0
    ) -> int:
        """Reset attempts and errors on one dead letter or all matching dead letters."""
        if job_id is not None:
            _integer(job_id, "job_id")
        if queue is not None:
            _name(queue, "queue")
        delay = _number(delay_s, "delay_s")
        with self._transaction() as db:
            now = self._clock()
            return db.execute(
                """UPDATE jobs SET state='pending', attempts=0, last_error=NULL,
                          run_at=?, updated_at=?, finished_at=NULL
                   WHERE state='dlq' AND (? IS NULL OR id=?) AND (? IS NULL OR queue=?)""",
                (now + delay, now, job_id, job_id, queue, queue),
            ).rowcount

    def purge_dlq(self, *, queue: str | None = None, older_than_s: float = 0) -> int:
        """Permanently delete matching dead letters, releasing their idempotency keys."""
        return self._delete_finished(older_than_s, queue, dlq=True)

    def prune(self, older_than_s: float, *, queue: str | None = None) -> int:
        """Remove only succeeded or cancelled jobs at least older_than_s seconds old."""
        return self._delete_finished(older_than_s, queue, dlq=False)

    def _delete_finished(self, age: float, queue: str | None, *, dlq: bool) -> int:
        if queue is not None:
            _name(queue, "queue")
        age = _number(age, "older_than_s")
        predicate = "state='dlq'" if dlq else "state IN ('succeeded', 'cancelled')"
        with self._transaction() as db:
            return db.execute(
                f"DELETE FROM jobs WHERE {predicate} AND finished_at<=? AND (? IS NULL OR queue=?)",
                (self._clock() - age, queue, queue),
            ).rowcount

    def cancel(self, job_id: int) -> bool:
        """Invalidate pending or leased work. A running handler may still have side effects."""
        _integer(job_id, "job_id")
        with self._transaction() as db:
            now = self._clock()
            return (
                db.execute(
                    """UPDATE jobs SET state='cancelled', worker_id=NULL, lease_token=NULL,
                          lease_until=NULL, updated_at=?, finished_at=?
                   WHERE id=? AND state IN ('pending', 'leased')""",
                    (now, now, job_id),
                ).rowcount
                == 1
            )

    def get(self, job_id: int) -> Job | None:
        """Read a snapshot, or None if the job does not exist."""
        _integer(job_id, "job_id")
        with self._transaction(write=False) as db:
            row = db.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
        return None if row is None else _job(row)

    def list_jobs(
        self, *, state: str | None = None, queue: str | None = None, limit: int = 100
    ) -> list[Job]:
        """Return the newest matching jobs first."""
        _integer(limit, "limit")
        clauses: list[str] = []
        params: list[str | int] = []
        if state is not None:
            if state not in STATES:
                raise ValueError("unknown job state")
            clauses.append("state=?")
            params.append(state)
        if queue is not None:
            clauses.append("queue=?")
            params.append(_name(queue, "queue"))
        where = " WHERE " + " AND ".join(clauses) if clauses else ""
        with self._transaction(write=False) as db:
            rows = db.execute(
                f"SELECT * FROM jobs{where} ORDER BY id DESC LIMIT ?", [*params, limit]
            ).fetchall()
        return [_job(row) for row in rows]

    def stats(self, queue: str | None = None) -> dict[str, int]:
        """Count states, ready and scheduled pending jobs, and expired leases in one snapshot."""
        params = [] if queue is None else [_name(queue, "queue")]
        where = " WHERE queue=?" if params else ""
        scope = " AND queue=?" if params else ""
        counts: dict[str, int] = dict.fromkeys(STATES, 0)
        with self._transaction(write=False) as db:
            now = self._clock()
            # Keep the state count on covering indexes, even with a large history of results.
            for row in db.execute(
                f"SELECT state, count(*) AS jobs FROM jobs{where} GROUP BY state", params
            ):
                counts[row["state"]] = row["jobs"]
            counts["total"] = sum(counts.values())
            counts["ready"] = db.execute(
                f"""SELECT count(*) FROM jobs INDEXED BY jobs_schedule
                    WHERE state='pending' AND run_at<=?{scope}""",
                [now, *params],
            ).fetchone()[0]
            counts["expired"] = db.execute(
                f"""SELECT count(*) FROM jobs INDEXED BY jobs_expiry
                    WHERE state='leased' AND lease_until<=?{scope}""",
                [now, *params],
            ).fetchone()[0]
        counts["scheduled"] = counts["pending"] - counts["ready"]
        return counts
