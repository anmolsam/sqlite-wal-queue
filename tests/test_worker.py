from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import pytest

from sqlite_wal_queue import Job, Queue, Worker, WorkerStats

from . import handlers
from .conftest import Clock, require_job


def test_worker_once_and_max_jobs(queue: Queue) -> None:
    worker = Worker(queue, handlers.double, concurrency=3)
    assert worker.run_once() == WorkerStats()
    ids = queue.enqueue_batch(range(8))
    assert worker.run_once() == WorkerStats(claimed=3, succeeded=3)
    assert queue.stats()["pending"] == 5
    run = worker.run(max_jobs=4)
    assert run == worker.stats == WorkerStats(claimed=4, succeeded=4)
    assert [require_job(queue, i).result for i in ids[:7]] == list(range(0, 14, 2))
    assert queue.stats()["pending"] == 1
    assert queue.stats()["leased"] == 0


def test_concurrent_handlers_and_automatic_recovery(queue: Queue, clock: Clock) -> None:
    barrier = threading.Barrier(4, timeout=4)

    def concurrent(job: Job) -> int:
        barrier.wait()
        return job.attempts

    ids = queue.enqueue_batch(range(4), queue="tasks")
    queue.enqueue("untouched")
    assert queue.claim("old", queue="tasks", lease_s=5) is not None
    clock.advance(5)
    stats = Worker(queue, concurrent, concurrency=4, queue_name="tasks").run_once()
    assert stats == WorkerStats(claimed=4, succeeded=4, reaped=1)
    assert require_job(queue, ids[0]).result == 2
    assert queue.stats("tasks")["succeeded"] == 4
    assert queue.stats("default")["pending"] == 1


def test_handler_exception_retry_and_dlq(queue: Queue) -> None:
    job_id = queue.enqueue("sensitive-payload", max_attempts=2)
    stats = Worker(queue, handlers.fail, backoff_s=0).run(max_jobs=2)
    assert stats == WorkerStats(claimed=2, failed=2)
    job = require_job(queue, job_id)
    assert job.state == "dlq"
    assert job.last_error == "RuntimeError"
    assert job.attempts == 2
    assert "sensitive" not in repr(job)
    assert "sensitive" not in repr(stats)


def test_long_running_handler_auto_renews_lease_and_stop_drains(db: Path) -> None:
    started = threading.Event()
    release = threading.Event()

    def wait_for_release(job: Job) -> bool:
        started.set()
        return release.wait(6)

    with Queue(db) as queue, Queue(db) as observer, ThreadPoolExecutor(1) as pool:
        first, second = queue.enqueue_batch([1, 2])
        worker = Worker(queue, wait_for_release, lease_s=0.6, poll_interval_s=2)
        run = pool.submit(worker.run)
        try:
            assert started.wait(3)
            with pytest.raises(RuntimeError, match="already running"):
                worker.run_once()
            initial = require_job(observer, first)
            worker.stop()
            time.sleep(0.75)
            renewed = require_job(observer, first)
            assert renewed.lease_until is not None and initial.lease_until is not None
            assert renewed.lease_until > initial.lease_until
            assert observer.reap_expired_leases() == 0
            assert not run.done()
        finally:
            worker.stop()
            release.set()
        assert run.result(timeout=3) == WorkerStats(claimed=1, succeeded=1)
        assert require_job(queue, first).result is True
        assert require_job(queue, second).state == "pending"


def test_late_worker_cannot_finish_reused_lease(queue: Queue, clock: Clock) -> None:
    job_id = queue.enqueue(1)

    def reclaim(job: Job) -> int:
        clock.advance(5)
        assert queue.reap_expired_leases() == 1
        assert queue.claim("worker") is not None
        return 3

    worker = Worker(queue, reclaim, worker_id="worker", lease_s=5)
    assert worker.run_once() == WorkerStats(claimed=1, lost_leases=1)
    other = require_job(queue, job_id)
    assert other.state == "leased"
    assert other.attempts == 2
    assert other.result is None


def test_signal_handlers_restored_including_ignored_sigint(queue: Queue) -> None:
    original = signal.signal(signal.SIGINT, signal.SIG_IGN)
    term = signal.getsignal(signal.SIGTERM)
    try:
        Worker(queue, handlers.double).run_once()
        assert signal.getsignal(signal.SIGINT) == signal.SIG_IGN
        assert signal.getsignal(signal.SIGTERM) == term
    finally:
        signal.signal(signal.SIGINT, original)


@pytest.mark.skipif(os.name != "posix", reason="POSIX subprocess signal delivery")
@pytest.mark.parametrize("signum", [signal.SIGINT, signal.SIGTERM])
def test_cli_drains_on_ignored_inherited_signal(db: Path, tmp_path: Path, signum: int) -> None:
    with Queue(db) as queue:
        first, second = queue.enqueue_batch([str(tmp_path), str(tmp_path)])
        launcher = (
            "import signal, sys; "
            "signal.signal(signal.SIGINT, signal.SIG_IGN); "
            "signal.signal(signal.SIGTERM, signal.SIG_IGN); "
            "from sqlite_wal_queue.cli import main; sys.exit(main())"
        )
        proc = subprocess.Popen(
            [
                sys.executable,
                "-c",
                launcher,
                "--db",
                str(db),
                "worker",
                "tests.handlers:block",
                "--lease-s",
                "1",
                "--poll-interval-s",
                "5",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            deadline = time.monotonic() + 8
            while not (tmp_path / "started").exists():
                assert proc.poll() is None
                assert time.monotonic() < deadline
                time.sleep(0.01)
            proc.send_signal(signum)
            time.sleep(0.1)
            assert proc.poll() is None
            (tmp_path / "release").touch()
            stdout, stderr = proc.communicate(timeout=5)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.communicate()
        assert proc.returncode == 0, stderr
        assert stderr == ""
        assert json.loads(stdout)["succeeded"] == 1
        assert require_job(queue, first).result == "drained"
        assert require_job(queue, second).state == "pending"
        assert queue.stats()["leased"] == 0


@pytest.mark.parametrize("timeout", [None, 5.0])
def test_invalid_result_is_a_failure(queue: Queue, timeout: float | None) -> None:
    job_id = queue.enqueue("input", max_attempts=1)
    stats = Worker(queue, handlers.invalid, timeout_s=timeout).run_once()
    assert stats == WorkerStats(claimed=1, failed=1)
    assert require_job(queue, job_id).state == "dlq"
    assert require_job(queue, job_id).last_error == "invalid JSON result"


def test_timeout_actually_stops_process(db: Path, tmp_path: Path) -> None:
    marker = tmp_path / "handler"
    with Queue(db) as q:
        job_id = q.enqueue(str(marker), max_attempts=1)
        worker = Worker(q, handlers.hang, timeout_s=1.5, lease_s=0.6)
        started = time.monotonic()
        assert worker.run_once() == WorkerStats(claimed=1, failed=1, timed_out=1)
        assert time.monotonic() - started < 8
        assert marker.is_file()
        if os.name == "posix":
            with pytest.raises(ProcessLookupError):
                os.kill(int(marker.read_text()), 0)
        assert not marker.with_suffix(".late").exists()
        job = require_job(q, job_id)
        assert job.state == "dlq"
        assert job.last_error == "job timed out"
        assert not q.ack(job_id, worker.worker_id)


def test_process_crash_and_large_result(queue: Queue) -> None:
    bad, good = queue.enqueue_batch([1, 2], max_attempts=1)
    assert Worker(queue, handlers.crash, timeout_s=5).run_once() == WorkerStats(
        claimed=1, failed=1
    )
    assert require_job(queue, bad).last_error == "handler process exited abnormally"
    assert Worker(queue, handlers.large, timeout_s=5).run_once() == WorkerStats(
        claimed=1, succeeded=1
    )
    assert require_job(queue, good).result == "x" * 500_000


@pytest.mark.parametrize(
    "kwargs",
    [
        {"concurrency": 0},
        {"lease_s": -1},
        {"timeout_s": 0},
        {"poll_interval_s": 0},
        {"worker_id": ""},
        {"queue_name": " "},
        {"backoff_s": -1},
    ],
)
def test_invalid_worker_options(queue: Queue, kwargs: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        Worker(queue, handlers.double, **kwargs)


def test_timeout_rejects_unpicklable_handler_before_claim(queue: Queue) -> None:
    job_id = queue.enqueue(1)
    with pytest.raises(ValueError, match="picklable"):
        Worker(queue, lambda job: job.id, timeout_s=1).run_once()
    job = require_job(queue, job_id)
    assert job.state == "pending"
    assert job.attempts == 0


@pytest.mark.skipif(os.name != "posix", reason="POSIX supervisor crash and inherited pipes")
def test_killing_supervisor_stops_timed_child_before_recovery(db: Path, tmp_path: Path) -> None:
    with Queue(db) as queue:
        job_id = queue.enqueue(str(tmp_path))
        process = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "sqlite_wal_queue",
                "--db",
                str(db),
                "worker",
                "tests.handlers:block",
                "--timeout-s",
                "30",
                "--lease-s",
                "1",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            start_new_session=True,
        )
        try:
            deadline = time.monotonic() + 8
            while not (tmp_path / "started").exists():
                assert process.poll() is None
                assert time.monotonic() < deadline
                time.sleep(0.01)
            process.kill()
            # The spawned child inherits these pipes. EOF requires it to exit too.
            process.communicate(timeout=5)
            assert process.returncode == -signal.SIGKILL
        finally:
            (tmp_path / "release").touch()
            if process.poll() is None:
                process.kill()
            process.communicate(timeout=5)
        assert not (tmp_path / "finished").exists()
        leased = require_job(queue, job_id)
        assert leased.state == "leased"
        assert leased.lease_until is not None
        with Queue(db, clock=Clock(leased.lease_until)) as recovery:
            assert recovery.reap_expired_leases() == 1
            retried = recovery.claim("replacement")
            assert retried is not None and retried.attempts == 2
            assert recovery.ack(job_id, "replacement")


def test_async_handler_is_rejected_without_consuming_attempts(queue: Queue) -> None:
    async def invalid(job: Job) -> int:
        return job.id

    job_id = queue.enqueue(1)
    with pytest.raises(ValueError, match="synchronous"):
        Worker(queue, invalid).run_once()
    assert require_job(queue, job_id).attempts == 0
    assert queue.stats()["ready"] == 1
