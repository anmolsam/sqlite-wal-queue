from __future__ import annotations

import multiprocessing
import os
import sqlite3
import threading
import time
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from contextlib import closing, nullcontext
from pathlib import Path

import pytest

from sqlite_wal_queue import JobSpec, Queue

from .conftest import Clock, require_job


def test_simultaneous_bootstrap_and_dedup(db: Path) -> None:
    workers = 12
    start = threading.Barrier(workers, timeout=10)

    def produce(index: int) -> tuple[int, int]:
        start.wait()
        with Queue(db) as q:
            ids = q.enqueue_batch(
                [JobSpec(index, idempotency_key="shared"), JobSpec(index, queue="unique")]
            )
            return ids[0], ids[1]

    with ThreadPoolExecutor(workers) as pool:
        results = list(pool.map(produce, range(workers)))
    assert len({shared for shared, _ in results}) == 1
    assert len({unique for _, unique in results}) == workers
    with Queue(db) as q:
        assert q.stats()["total"] == workers + 1
        assert q.stats("unique")["total"] == workers
        assert q.stats("default")["total"] == 1
        assert q._db.execute("PRAGMA integrity_check").fetchone()[0] == "ok"


def _drain(q: Queue, worker: str, batch: int) -> list[int]:
    ids: list[int] = []
    while jobs := q.claim_batch(worker, limit=batch):
        for job in jobs:
            assert job.state == "leased"
            assert job.attempts == 1
            assert job.worker_id == worker
            assert q.ack(job.id, worker, result=job.payload, lease_token=job.lease_token)
            ids.append(job.id)
    return ids


@pytest.mark.parametrize("shared", [True, False])
def test_many_threads_never_claim_twice(db: Path, shared: bool) -> None:
    workers = 8
    start = threading.Barrier(workers, timeout=10)
    with Queue(db) as main:
        ids = main.enqueue_batch(range(350))

        def consume(index: int) -> list[int]:
            with nullcontext(main) if shared else Queue(db) as q:
                start.wait()
                return _drain(q, str(index), index + 1)

        with ThreadPoolExecutor(workers) as pool:
            batches = list(pool.map(consume, range(workers)))
        assert sorted(job for batch in batches for job in batch) == ids
        assert main.stats()["succeeded"] == len(ids)
        assert main.stats()["leased"] == 0
        assert all(job.result == job.payload for job in main.list_jobs(limit=len(ids)))


def _process_consumer(db: Path, index: int) -> tuple[int, list[int]]:
    with Queue(db) as q:
        shared = q.enqueue(index, queue="dedup", idempotency_key="same-key")
        return shared, _drain(q, f"process-{index}", 3)


def test_competing_processes(db: Path) -> None:
    spawn = multiprocessing.get_context("spawn")
    with Queue(db) as queue:
        expected = queue.enqueue_batch(range(400))
        with ProcessPoolExecutor(4, mp_context=spawn) as pool:
            futures = [pool.submit(_process_consumer, db, index) for index in range(4)]
            results = [f.result(timeout=30) for f in futures]
        assert len({job_id for job_id, _ in results}) == 1
        assert sorted(j for _, ids in results for j in ids) == expected
        assert queue.stats("default")["succeeded"] == len(expected)
        assert queue.stats("dedup")["total"] == 1
        assert queue._db.execute("PRAGMA integrity_check").fetchone()[0] == "ok"


def _crash_after_claim(db: Path) -> None:
    q = Queue(db, clock=Clock())
    assert len(q.claim_batch("crash", limit=2, lease_s=5)) == 2
    os._exit(17)


def test_process_crash_recovery_without_clean_close(db: Path, clock: Clock) -> None:
    with Queue(db, clock=clock) as q:
        retry, dead = q.enqueue_batch(["retry", JobSpec("dead", max_attempts=1)])
    process = multiprocessing.get_context("spawn").Process(
        target=_crash_after_claim, args=(db,)
    )
    process.start()
    try:
        process.join(15)
        assert process.exitcode == 17
    finally:
        if process.is_alive():
            process.kill()
            process.join()
        process.close()
    with Queue(db, clock=clock) as recovered:
        assert recovered.stats()["leased"] == 2
        assert recovered.reap_expired_leases() == 0
        clock.advance(5)
        assert recovered.reap_expired_leases() == 2
        assert require_job(recovered, dead).state == "dlq"
        assert not recovered.ack(retry, "crash")
        job = recovered.claim("replacement")
        assert job is not None and job.id == retry and job.attempts == 2
        assert recovered.ack(retry, "replacement")
        assert recovered.stats()["pending"] == 0
        assert recovered.stats()["dlq"] == 1
        assert recovered._db.execute("PRAGMA integrity_check").fetchone()[0] == "ok"


def test_locked_writer_does_not_block_reads_and_failure_rolls_back(db: Path) -> None:
    with Queue(db, busy_timeout_ms=30) as q, closing(sqlite3.connect(db)) as blocker:
        job_id = q.enqueue(42)
        blocker.execute("BEGIN IMMEDIATE")
        blocker.execute("UPDATE jobs SET priority=5")
        assert require_job(q, job_id).priority == 0
        assert q.stats()["pending"] == 1
        with pytest.raises(sqlite3.OperationalError, match="locked"):
            q.enqueue(0)
        blocker.commit()
        assert q.stats()["total"] == 1
        assert require_job(q, job_id).priority == 5
        assert q.enqueue(0) > job_id


def test_expiry_evaluated_after_waiting_for_write_lock(db: Path, clock: Clock) -> None:
    with Queue(db, clock=clock) as q, closing(sqlite3.connect(db)) as blocker:
        job_id = q.enqueue(0)
        assert q.claim("late", lease_s=2) is not None
        blocker.execute("BEGIN IMMEDIATE")
        started = threading.Event()

        def attempt_ack() -> bool:
            started.set()
            return q.ack(job_id, "late")

        with ThreadPoolExecutor(1) as pool:
            future = pool.submit(attempt_ack)
            assert started.wait(2)
            time.sleep(0.03)
            assert not future.done()
            clock.advance(2)
            blocker.commit()
            assert not future.result(timeout=5)
        assert q.stats()["expired"] == 1
        assert q.reap_expired_leases() == 1


def test_racing_reapers_only_recover_each_job_once(db: Path, clock: Clock) -> None:
    with Queue(db, clock=clock) as q:
        q.enqueue_batch(range(80), max_attempts=1)
        assert len(q.claim_batch("stalled", limit=80, lease_s=1)) == 80
        clock.advance(1)

        def reap(_: int) -> int:
            with Queue(db, clock=clock) as reaper:
                return reaper.reap_expired_leases(limit=15)

        with ThreadPoolExecutor(8) as pool:
            assert sum(pool.map(reap, range(8))) == 80
        assert q.stats()["dlq"] == 80
        assert q.stats()["leased"] == 0


def test_idle_claim_and_reap_do_not_take_writer_lock(db: Path) -> None:
    with Queue(db, busy_timeout_ms=0) as q, closing(sqlite3.connect(db)) as writer:
        q.enqueue("scheduled", delay_s=600)
        q.enqueue("leased")
        assert q.claim("owner") is not None
        writer.execute("BEGIN IMMEDIATE")
        assert q.claim("idle") is None
        assert q.reap_expired_leases() == 0
        assert q.stats()["scheduled"] == 1
        assert q.stats()["leased"] == 1
