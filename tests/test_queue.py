from __future__ import annotations

import math
import sqlite3
from collections.abc import Iterator
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest

from sqlite_wal_queue import SCHEMA_VERSION, JobSpec, Queue, SchemaError, SQLiteQueue

from .conftest import Clock, require_job


def test_open_pragmas_and_reopen(db: Path) -> None:
    with Queue(db, busy_timeout_ms=1234) as q:
        assert q._db.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
        assert q._db.execute("PRAGMA busy_timeout").fetchone()[0] == 1234
        assert q._db.execute("PRAGMA synchronous").fetchone()[0] == 1
        assert q._db.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION
        assert q._db.execute("PRAGMA application_id").fetchone()[0] != 0
        assert q.stats()["total"] == 0
        job_id = q.enqueue({"task": "save", "description": "café"}, tags={"project": "demo"})
    q.close()
    with pytest.raises(sqlite3.ProgrammingError):
        q.stats()
    with SQLiteQueue(db) as reopened:
        assert reopened.stats()["ready"] == 1
        job = require_job(reopened, job_id)
        assert job.state == "pending"
        assert job.payload["description"] == "café"
        assert job.tags == {"project": "demo"}
        assert job.attempts == 0
        assert job.finished_at is None
        assert job.updated_at == job.created_at == job.run_at
        assert reopened.get(1000) is None


def test_read_only_no_creation_or_modification(db: Path) -> None:
    with pytest.raises(sqlite3.OperationalError):
        Queue(db, read_only=True)
    assert not db.exists()
    with Queue(db) as writer:
        job_id = writer.enqueue(1)
        with Queue(db, read_only=True) as reader:
            assert reader._db.execute("PRAGMA query_only").fetchone()[0] == 1
            with pytest.raises(sqlite3.OperationalError):
                reader.enqueue(2)
            with pytest.raises(sqlite3.OperationalError):
                reader.cancel(job_id)
            with pytest.raises(sqlite3.OperationalError):
                reader._db.execute("DELETE FROM jobs")
            assert reader.stats()["total"] == 1
            writer.enqueue(2)
            assert reader.stats()["total"] == 2
            assert reader.list_jobs() == writer.list_jobs()


def test_real_filename_with_uri_characters(tmp_path: Path) -> None:
    db = tmp_path / "data # % ?mode=ro.db"
    with Queue(db) as q:
        job_id = q.enqueue("works")
    assert db.is_file()
    with Queue(db, read_only=True) as q:
        assert require_job(q, job_id).payload == "works"


def test_schema_migration_preserves_queued_rows(db: Path) -> None:
    from sqlite_wal_queue.queue import _APPLICATION_ID, _MIGRATIONS

    with closing(sqlite3.connect(db, isolation_level=None)) as raw:
        for sql in _MIGRATIONS[0]:
            raw.execute(sql)
        raw.execute(f"PRAGMA application_id={_APPLICATION_ID}")
        raw.execute("PRAGMA user_version=1")
        raw.execute(
            """INSERT INTO jobs (queue, payload, priority, run_at, max_attempts, created_at, updated_at)
               VALUES ('default', '42', 0, 0, 2, 1, 1)"""
        )
    with pytest.raises(SchemaError):
        Queue(db, read_only=True)
    with Queue(db) as q:
        assert q._db.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION
        job = q.claim("runner")
        assert job is not None
        assert job.payload == 42
        assert job.tags == {}
        assert q.ack(job.id, "runner")
    with Queue(db) as q:
        assert q.stats()["succeeded"] == 1
        assert q._db.execute("PRAGMA integrity_check").fetchone()[0] == "ok"


def test_reject_other_database_without_changing_journal_mode(db: Path) -> None:
    with closing(sqlite3.connect(db)) as raw:
        raw.execute("CREATE TABLE other(value TEXT)")
        raw.execute("INSERT INTO other VALUES ('preserved')")
        raw.commit()
        mode = raw.execute("PRAGMA journal_mode").fetchone()
        with pytest.raises(SchemaError):
            Queue(db)
        assert raw.execute("PRAGMA journal_mode").fetchone() == mode
        assert raw.execute("PRAGMA user_version").fetchone()[0] == 0
        assert raw.execute("SELECT * FROM other").fetchone() == ("preserved",)


def test_future_schema_is_not_downgraded(db: Path) -> None:
    with Queue(db) as q:
        q._db.execute(f"PRAGMA user_version={SCHEMA_VERSION + 1}")
    with pytest.raises(SchemaError):
        Queue(db)
    with closing(sqlite3.connect(db)) as raw:
        assert raw.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION + 1


def test_priority_fifo_and_queue_isolation(queue: Queue) -> None:
    ids = queue.enqueue_batch(
        [
            JobSpec({"task": 1}, priority=-10),
            JobSpec({"task": 2}, priority=3),
            JobSpec({"task": 3}, priority=3),
            JobSpec({"task": 4}, priority=10, queue="special"),
            JobSpec({"task": 5}, priority=3),
            JobSpec({"task": 6}),
        ]
    )
    assert ids == sorted(set(ids))
    first = queue.claim_batch("a", limit=2)
    assert [job.id for job in first] == ids[1:3]
    assert all(job.worker_id == "a" and job.attempts == 1 for job in first)
    rest = queue.claim_batch("b", limit=100)
    assert [job.id for job in rest] == [ids[4], ids[5], ids[0]]
    assert queue.claim("c") is None
    other = queue.claim("c", queue="special")
    assert other is not None and other.id == ids[3]
    assert queue.stats()["leased"] == len(ids)
    assert queue.stats("special")["leased"] == 1
    assert queue.stats("missing")["total"] == 0


def test_schedule_and_metrics(queue: Queue, clock: Clock) -> None:
    delayed = queue.enqueue("later", delay_s=5.25, priority=100)
    epoch = queue.enqueue("later too", run_at=clock() + 6)
    instant = datetime.fromtimestamp(clock() + 7, tz=timezone.utc)
    at_time = queue.enqueue("latest", run_at=instant)
    ready = queue.enqueue("ready")
    assert queue.stats() == dict(
        total=4,
        pending=4,
        ready=1,
        scheduled=3,
        expired=0,
        leased=0,
        succeeded=0,
        dlq=0,
        cancelled=0,
    )
    assert queue.claim("w") == queue.get(ready)
    assert queue.claim("w") is None
    clock.advance(5.24)
    assert queue.claim_batch("w", limit=5) == []
    clock.advance(0.01)
    assert queue.claim("w") == queue.get(delayed)
    assert queue.stats()["scheduled"] == 2
    clock.advance(1.75)
    assert [j.id for j in queue.claim_batch("w", limit=2)] == [epoch, at_time]
    assert queue.stats()["scheduled"] == 0


def test_batch_defaults_any_json_and_no_aliasing(queue: Queue, clock: Clock) -> None:
    payload = {"payload": "also a valid key", "items": [None, 4, 0.25]}
    values = [payload, ["a", {"one": 1}], True, 0, None, "text"]
    ids = queue.enqueue_batch(iter(values), queue="x", priority=7, tags=["demo"], delay_s=2)
    assert len(ids) == len(values)
    jobs = queue.list_jobs(queue="x")
    assert [job.payload for job in reversed(jobs)] == values
    assert all(job.priority == 7 and job.tags == ["demo"] for job in jobs)
    assert all(job.run_at == clock() + 2 for job in jobs)
    payload["items"] = []
    assert require_job(queue, ids[0]).payload["items"] == [None, 4, 0.25]
    assert queue.enqueue_batch([]) == []
    assert queue.claim("w", queue="x") is None


def test_idempotency_is_scoped_and_persistent(queue: Queue, db: Path) -> None:
    key = "outbound:1"
    one = JobSpec(1, idempotency_key=key, tags={"group": "one"})
    two = JobSpec(2, idempotency_key=key, priority=100)
    three = JobSpec(3, queue="another", idempotency_key=key)
    ids = queue.enqueue_batch([one, two, three, 4, 4])
    assert ids[0] == ids[1]
    assert len(set(ids)) == 4
    original = require_job(queue, ids[0])
    assert original.payload == 1
    assert original.tags == {"group": "one"}
    assert original.priority == 0
    assert queue.claim("worker") == queue.get(ids[0])
    assert queue.enqueue(None, idempotency_key=key) == ids[0]
    assert queue.ack(ids[0], "worker", result={"ok": True})
    with Queue(db) as other:
        assert other.enqueue("duplicate", idempotency_key=key) == ids[0]
        assert other.enqueue(0, queue="another", idempotency_key=key) == ids[2]
    assert queue.prune(0) == 1
    assert queue.enqueue(0, idempotency_key=key) > max(ids)


def test_batch_rollback_on_database_error(queue: Queue) -> None:
    queue._db.execute(
        """CREATE TRIGGER abort_second BEFORE INSERT ON jobs WHEN NEW.priority=2
           BEGIN SELECT RAISE(ABORT, 'injected failure'); END"""
    )
    with pytest.raises(sqlite3.IntegrityError):
        queue.enqueue_batch([1, JobSpec(2, priority=2), 3])
    assert queue.stats()["total"] == 0
    assert queue.enqueue("usable") == 1


def test_batch_validation_or_iteration_failure_writes_nothing(queue: Queue) -> None:
    def failing() -> Iterator[int]:
        yield 1
        raise RuntimeError

    with pytest.raises(RuntimeError):
        queue.enqueue_batch(failing())
    with pytest.raises(ValueError):
        queue.enqueue_batch([1, JobSpec(2, max_attempts=0)])
    assert queue.list_jobs() == []


def test_filter_and_cancel_inflight(queue: Queue, clock: Clock) -> None:
    ids = queue.enqueue_batch([1, 2, 3, 4])
    other = queue.enqueue(5, queue="archive")
    assert queue.claim("a") is not None
    assert queue.cancel(ids[0])
    assert not queue.cancel(ids[0])
    assert not queue.cancel(111)
    assert not queue.ack(ids[0], "a")
    assert not queue.nack(ids[0], "a")
    assert not queue.heartbeat(ids[0], "a", 20)
    cancelled = require_job(queue, ids[0])
    assert cancelled.finished_at == clock()
    assert cancelled.worker_id is None
    assert cancelled.lease_until is None
    assert cancelled.lease_token is None
    assert queue.cancel(other)
    assert [j.id for j in queue.list_jobs(state="cancelled")] == [other, ids[0]]
    assert [j.id for j in queue.list_jobs(queue="default", limit=2)] == [ids[3], ids[2]]
    assert queue.list_jobs(queue="archive", state="pending") == []
    assert queue.list_jobs(queue="archive", state="cancelled") == [queue.get(other)]
    assert queue.claim("b") is not None
    assert queue.ack(ids[1], "b")
    assert not queue.cancel(ids[1])
    assert queue.stats()["cancelled"] == 2


def test_sql_metacharacters_are_data(queue: Queue) -> None:
    name = "x' OR 1=1 --"
    queue.enqueue("other")
    job_id = queue.enqueue("data", queue=name, idempotency_key=name)
    assert queue.enqueue("other data", queue=name, idempotency_key=name) == job_id
    assert queue.stats(name)["total"] == 1
    assert len(queue.list_jobs(queue=name)) == 1
    assert queue.claim(name, queue=name) is not None
    assert queue.ack(job_id, name)
    assert queue.prune(0, queue=name) == 1
    assert queue.stats()["pending"] == 1


@pytest.mark.parametrize(
    "kwargs",
    [
        {"priority": True},
        {"priority": 2**63},
        {"priority": -(2**63) - 1},
        {"max_attempts": 0},
        {"max_attempts": 1.5},
        {"delay_s": -1},
        {"delay_s": math.inf},
        {"run_at": math.nan},
        {"run_at": datetime(2030, 1, 1)},
        {"delay_s": 1, "run_at": 1},
        {"queue": ""},
        {"queue": "  "},
        {"idempotency_key": ""},
        {"tags": 1},
        {"tags": [None]},
    ],
)
def test_invalid_options_are_rejected(queue: Queue, kwargs: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        queue.enqueue({}, **kwargs)
    assert queue.stats()["total"] == 0


@pytest.mark.parametrize("payload", [object(), {1: 3}, b"bytes", [math.nan], {"key": math.inf}])
def test_non_json_not_stored(queue: Queue, payload: object) -> None:
    with pytest.raises(ValueError):
        queue.enqueue(payload)
    job_id = queue.enqueue(0)
    assert queue.claim("w") is not None
    with pytest.raises(ValueError):
        queue.ack(job_id, "w", payload)
    assert require_job(queue, job_id).state == "leased"


def test_invalid_arguments(queue: Queue, db: Path) -> None:
    for invalid_path in ("", ":memory:"):
        with pytest.raises(ValueError):
            Queue(invalid_path)
    with pytest.raises(ValueError):
        Queue(db, busy_timeout_ms=-1)
    with pytest.raises(ValueError):
        queue.claim(" ")
    with pytest.raises(ValueError):
        queue.claim("w", lease_s=0)
    with pytest.raises(ValueError):
        queue.claim_batch("w", limit=0)
    with pytest.raises(ValueError):
        queue.list_jobs(state="not-a-state")
    with pytest.raises(ValueError):
        queue.list_jobs(limit=-1)
    with pytest.raises(ValueError):
        queue.heartbeat(1, "w", -1)
    with pytest.raises(ValueError):
        queue.nack(1, "w", backoff_s=-0.1)
    with pytest.raises(ValueError):
        queue.prune(-1)
    with pytest.raises(ValueError):
        queue.reap_expired_leases(limit=0)


def test_batch_claim_is_atomic_on_database_failure(queue: Queue) -> None:
    ids = queue.enqueue_batch([1, 2, 3])
    queue._db.execute(
        """CREATE TRIGGER fail_claim BEFORE UPDATE ON jobs WHEN NEW.id=2
           BEGIN SELECT RAISE(ABORT, 'failed claim'); END"""
    )
    with pytest.raises(sqlite3.IntegrityError):
        queue.claim_batch("owner", limit=3)
    assert queue.stats()["pending"] == 3
    assert queue.stats()["leased"] == 0
    assert all(job.attempts == 0 and job.lease_token is None for job in queue.list_jobs())
    queue._db.execute("DROP TRIGGER fail_claim")
    assert [job.id for job in queue.claim_batch("owner", limit=3)] == ids
