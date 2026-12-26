from __future__ import annotations

from pathlib import Path

import pytest

from sqlite_wal_queue import JobSpec, Queue

from .conftest import Clock, require_job


def test_heartbeat_and_owner_checks(queue: Queue, clock: Clock) -> None:
    job_id = queue.enqueue({"batch": 1}, max_attempts=4)
    original = queue.claim("owner", lease_s=10)
    assert original is not None
    assert original.id == job_id
    assert original.state == "leased"
    assert original.lease_until == clock() + 10
    assert original.lease_token
    assert not queue.heartbeat(job_id, "other", 100)
    assert not queue.ack(job_id, "other", 1)
    assert not queue.nack(job_id, "other", "failed")
    assert not queue.ack(job_id, "owner", lease_token="wrong")
    assert queue.get(job_id) == original
    clock.advance(4)
    assert queue.heartbeat(job_id, "owner", 1)
    assert require_job(queue, job_id).lease_until == original.lease_until
    assert queue.heartbeat(job_id, "owner", 12, lease_token=original.lease_token)
    renewed = require_job(queue, job_id)
    assert renewed.lease_until == clock() + 12
    assert renewed.updated_at == clock()
    assert renewed.attempts == 1
    clock.advance(7)
    assert queue.reap_expired_leases() == 0
    result = {"count": 10, "ok": True}
    assert queue.ack(job_id, "owner", result=result, lease_token=original.lease_token)
    done = require_job(queue, job_id)
    assert done.state == "succeeded"
    assert done.result == result
    assert done.finished_at == done.updated_at == clock()
    assert done.worker_id is None
    assert done.lease_until is None
    assert done.lease_token is None
    assert not queue.ack(job_id, "owner")
    assert not queue.heartbeat(job_id, "owner", 1)
    assert not queue.nack(job_id, "owner")
    assert queue.get(job_id) == done


def test_expiry_exact_boundary_and_fencing_reused_worker_id(queue: Queue, clock: Clock) -> None:
    job_id = queue.enqueue("work")
    first = queue.claim("same", lease_s=3)
    assert first is not None
    old = first.lease_token
    assert old is not None
    clock.advance(3)
    assert queue.stats()["expired"] == 1
    assert not queue.ack(job_id, "same")
    assert not queue.nack(job_id, "same")
    assert not queue.heartbeat(job_id, "same", 2)
    assert queue.get(job_id) == first
    assert queue.reap_expired_leases() == 1
    assert queue.reap_expired_leases() == 0
    pending = require_job(queue, job_id)
    assert pending.state == "pending"
    assert pending.last_error == "lease expired"
    assert pending.attempts == 1
    assert pending.run_at == clock()
    assert pending.lease_token is None
    second = queue.claim("same")
    assert second is not None
    assert second.lease_token and second.lease_token != old
    assert second.attempts == 2
    assert not queue.heartbeat(job_id, "same", 10, lease_token=old)
    assert not queue.nack(job_id, "same", lease_token=old)
    assert not queue.ack(job_id, "same", lease_token=old)
    assert queue.get(job_id) == second
    assert queue.ack(job_id, "same", lease_token=second.lease_token)
    assert require_job(queue, job_id).last_error is None


def test_reap_scopes_limits_and_exhaustion(queue: Queue, clock: Clock, db: Path) -> None:
    ids = queue.enqueue_batch([JobSpec("a", max_attempts=1), "b", "c"])
    isolated = queue.enqueue(0, queue="special", max_attempts=1)
    other = queue.claim("w", queue="special", lease_s=1)
    assert other is not None
    assert len(queue.claim_batch("w", limit=2, lease_s=2)) == 2
    assert queue.claim("w", lease_s=5) is not None
    clock.advance(2)
    assert queue.stats()["expired"] == 3
    with Queue(db, clock=clock) as reaper:
        assert reaper.reap_expired_leases(queue="default", limit=1) == 1
        dead = require_job(queue, ids[0])
        assert dead.state == "dlq"
        assert dead.finished_at == clock()
        assert dead.attempts == dead.max_attempts == 1
        assert dead.worker_id is None
        assert reaper.reap_expired_leases(queue="default") == 1
        assert reaper.reap_expired_leases(queue="default") == 0
        assert reaper.reap_expired_leases() == 1
    assert require_job(queue, isolated).state == "dlq"
    assert require_job(queue, ids[1]).state == "pending"
    assert require_job(queue, ids[2]).state == "leased"
    assert queue.stats()["expired"] == 0
    assert queue.stats()["leased"] == 1
    assert queue.stats()["dlq"] == 2


def test_explicit_retry_delay_and_dlq_round_trip(queue: Queue, clock: Clock) -> None:
    job_id = queue.enqueue(10, max_attempts=2, idempotency_key="once", tags=["key"])
    first = queue.claim("a")
    assert first is not None
    assert queue.nack(job_id, "a", "transient", backoff_s=2)
    retry = require_job(queue, job_id)
    assert retry.state == "pending"
    assert retry.run_at == clock() + 2
    assert retry.attempts == 1
    assert retry.last_error == "transient"
    assert retry.lease_until is None
    assert retry.finished_at is None
    assert queue.claim("b") is None
    assert queue.requeue_dlq(job_id) == 0
    clock.advance(2)
    second = queue.claim("b")
    assert second is not None
    assert second.attempts == 2
    assert queue.nack(job_id, "b", "permanent", backoff_s=0)
    failed = require_job(queue, job_id)
    assert failed.state == "dlq"
    assert failed.last_error == "permanent"
    assert failed.finished_at == clock()
    assert queue.claim("b") is None
    assert not queue.cancel(job_id)
    assert queue.prune(0) == 0
    assert queue.enqueue(42, idempotency_key="once") == job_id
    assert queue.requeue_dlq(job_id, queue="elsewhere") == 0
    assert queue.requeue_dlq(job_id, delay_s=1) == 1
    assert queue.requeue_dlq(job_id) == 0
    reset = require_job(queue, job_id)
    assert reset.state == "pending"
    assert reset.payload == 10
    assert reset.attempts == 0
    assert reset.last_error is None
    assert reset.finished_at is None
    assert reset.tags == ["key"]
    assert queue.claim("a") is None
    clock.advance(1)
    reissued = queue.claim("a")
    assert reissued is not None and reissued.attempts == 1
    assert not queue.ack(job_id, "a", lease_token=first.lease_token)
    assert queue.ack(job_id, "a", result=123)
    assert require_job(queue, job_id).result == 123


def test_exponential_jitter_and_cap(
    queue: Queue, clock: Clock, monkeypatch: pytest.MonkeyPatch
) -> None:
    ranges: list[tuple[float, float]] = []

    def jitter(start: float, end: float) -> float:
        ranges.append((start, end))
        return start + 0.25 * (end - start)

    monkeypatch.setattr("sqlite_wal_queue.queue.random.uniform", jitter)
    job_id = queue.enqueue(0, max_attempts=24)
    for attempt in range(1, 21):
        lease = queue.claim("worker")
        assert lease is not None and lease.attempts == attempt
        assert queue.nack(job_id, "worker", error="retry")
        pending = require_job(queue, job_id)
        ceiling = min(2 ** (attempt - 1), 300)
        assert ranges[-1] == (ceiling / 2, ceiling)
        assert pending.run_at == clock() + 0.625 * ceiling
        assert queue.claim("worker") is None
        clock.advance(pending.run_at - clock())
    assert queue.claim("worker") is not None
    assert queue.nack(job_id, "worker", backoff_s=0)
    assert len(ranges) == 20
    assert queue.claim("worker") is not None


def test_prune_and_purge_only_terminal_matching_jobs(queue: Queue, clock: Clock) -> None:
    done, cancelled, failed, inflight, waiting = queue.enqueue_batch(
        [1, 2, JobSpec(3, max_attempts=1), 4, 5]
    )
    assert queue.claim("a") is not None and queue.ack(done, "a")
    assert queue.cancel(cancelled)
    assert queue.claim("a") is not None and queue.nack(failed, "a")
    assert queue.claim("a") is not None
    alternate = queue.enqueue(6, queue="x", max_attempts=1)
    assert queue.claim("b", queue="x") is not None
    clock.advance(5)
    assert queue.nack(alternate, "b")
    recent = queue.enqueue(7, queue="x")
    assert queue.cancel(recent)
    assert queue.prune(6) == 0
    assert queue.prune(5, queue="x") == 0
    assert queue.prune(5) == 2
    assert queue.get(done) is None and queue.get(cancelled) is None
    assert queue.get(recent) is not None
    assert queue.stats()["dlq"] == 2
    assert queue.purge_dlq(queue="x", older_than_s=1) == 0
    assert queue.purge_dlq(older_than_s=5) == 1
    assert queue.get(failed) is None
    assert queue.requeue_dlq(queue="default") == 0
    assert queue.requeue_dlq(queue="x") == 1
    assert require_job(queue, inflight).state == "leased"
    assert require_job(queue, waiting).state == "pending"
    assert require_job(queue, alternate).state == "pending"
    assert queue.purge_dlq() == 0
