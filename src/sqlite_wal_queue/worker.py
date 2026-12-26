"""Bounded workers with automatic lease renewal and optional process timeouts."""

from __future__ import annotations

import inspect
import json
import multiprocessing
import os
import pickle
import signal
import threading
import time
import uuid
from collections.abc import Callable, Iterator
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass
from multiprocessing.connection import Connection
from types import FrameType

from .models import Job, WorkerStats, _encode, _integer, _name, _number
from .queue import SQLiteQueue

Handler = Callable[[Job], object]


@dataclass(frozen=True, slots=True)
class _Outcome:
    result: object = None
    error: str | None = None
    timed_out: bool = False


def _invoke(handler: Handler, job: Job) -> _Outcome:
    try:
        result = handler(job)
        if inspect.iscoroutine(result):
            result.close()
            return _Outcome(error="invalid JSON result")
        return _Outcome(result=result)
    except Exception as exc:
        # Messages and tracebacks often contain payload data or credentials.
        return _Outcome(error=type(exc).__name__)


def _watch_supervisor() -> None:
    # A killed supervisor can no longer enforce the timeout or renew our lease.
    parent = multiprocessing.parent_process()
    if parent is not None:
        parent.join()
        os._exit(1)


def _child(handler: Handler, job: Job, sender: Connection) -> None:
    # The supervisor owns terminal signals and drains already leased work.
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    threading.Thread(target=_watch_supervisor, daemon=True).start()
    with sender:
        outcome = _invoke(handler, job)
        try:
            message = _encode([outcome.result, outcome.error])
        except ValueError:
            message = _encode([None, "invalid JSON result"])
        sender.send_bytes(message.encode())


def _isolated(handler: Handler, job: Job, timeout_s: float) -> _Outcome:
    context = multiprocessing.get_context("spawn")
    receiver, sender = context.Pipe(duplex=False)
    process = context.Process(target=_child, args=(handler, job, sender))
    timeout = _Outcome(error="job timed out", timed_out=True)
    with receiver, sender:
        try:
            process.start()
            sender.close()
            deadline = time.monotonic() + timeout_s
            # Drain the pipe before joining. A large result can fill its buffer.
            if not receiver.poll(timeout_s):
                return timeout
            result, error = json.loads(receiver.recv_bytes())
            process.join(max(0, deadline - time.monotonic()))
            if process.is_alive():
                return timeout
            if process.exitcode != 0:
                return _Outcome(error="handler process exited abnormally")
            return _Outcome(result=result, error=error)
        except (EOFError, OSError):
            return _Outcome(error="handler process exited abnormally")
        finally:
            if process.pid is not None:
                if process.is_alive():
                    process.kill()
                process.join()
            process.close()


class Worker:
    """Run a synchronous handler on leased jobs until stopped or the run limit is reached."""

    def __init__(
        self,
        queue: SQLiteQueue,
        handler: Handler,
        *,
        queue_name: str = "default",
        worker_id: str | None = None,
        concurrency: int = 1,
        lease_s: float = 30,
        poll_interval_s: float = 0.25,
        timeout_s: float | None = None,
        backoff_s: float | None = None,
    ) -> None:
        if not callable(handler):
            raise TypeError("handler must be callable")
        for target in (handler, type(handler).__call__):
            if inspect.iscoroutinefunction(target) or inspect.isasyncgenfunction(target):
                raise ValueError("handler must be synchronous")
        self.queue = queue
        self.handler = handler
        self.queue_name = _name(queue_name, "queue_name")
        self.worker_id = (
            uuid.uuid4().hex if worker_id is None else _name(worker_id, "worker_id")
        )
        self.concurrency = _integer(concurrency, "concurrency")
        self.lease_s = _number(lease_s, "lease_s", positive=True)
        self.poll_interval_s = _number(poll_interval_s, "poll_interval_s", positive=True)
        self.timeout_s = (
            None if timeout_s is None else _number(timeout_s, "timeout_s", positive=True)
        )
        if self.timeout_s is not None:
            try:
                pickle.dumps(handler)
            except (AttributeError, TypeError, pickle.PicklingError) as exc:
                raise ValueError("timeout_s requires a picklable, importable handler") from exc
        self.backoff_s = None if backoff_s is None else _number(backoff_s, "backoff_s")
        self.stats = WorkerStats()
        self._stopping = False
        self._wake = threading.Event()
        self._running = threading.Lock()

    def stop(self) -> None:
        """Stop accepting new work and drain jobs already claimed."""
        self._stopping = True
        self._wake.set()

    def _signal(self, signum: int, frame: FrameType | None) -> None:
        # Avoid taking a non-reentrant Event lock from inside a Python signal handler.
        self._stopping = True

    @contextmanager
    def _signals(self, install: bool) -> Iterator[None]:
        if not install or threading.current_thread() is not threading.main_thread():
            yield
            return
        previous_int = signal.signal(signal.SIGINT, self._signal)
        previous_term = signal.signal(signal.SIGTERM, self._signal)
        try:
            yield
        finally:
            signal.signal(signal.SIGINT, previous_int)
            signal.signal(signal.SIGTERM, previous_term)

    def _execute(self, job: Job) -> _Outcome:
        if self.timeout_s is None:
            return _invoke(self.handler, job)
        return _isolated(self.handler, job, self.timeout_s)

    def _finish(self, job: Job, outcome: _Outcome) -> None:
        if outcome.timed_out:
            self.stats.timed_out += 1
        error = outcome.error
        if error is None:
            try:
                accepted = self.queue.ack(
                    job.id, self.worker_id, outcome.result, lease_token=job.lease_token
                )
            except ValueError:
                error = "invalid JSON result"
        if error is not None:
            accepted = self.queue.nack(
                job.id, self.worker_id, error, self.backoff_s, lease_token=job.lease_token
            )
        if not accepted:
            self.stats.lost_leases += 1
        elif error is None:
            self.stats.succeeded += 1
        else:
            self.stats.failed += 1

    def run_once(self) -> WorkerStats:
        """Claim one batch of up to concurrency jobs, drain it and return."""
        return self.run(once=True)

    def run(
        self,
        *,
        once: bool = False,
        max_jobs: int | None = None,
        install_signal_handlers: bool = True,
    ) -> WorkerStats:
        """Poll continuously unless once is set. max_jobs counts attempts, including retries."""
        if max_jobs is not None:
            _integer(max_jobs, "max_jobs")
        if not self._running.acquire(blocking=False):
            raise RuntimeError("worker is already running")
        try:
            self.stats = WorkerStats()
            with (
                self._signals(install_signal_handlers),
                ThreadPoolExecutor(self.concurrency) as pool,
            ):
                self._poll(pool, once, max_jobs)
            return self.stats
        finally:
            self._running.release()

    def _poll(self, pool: ThreadPoolExecutor, once: bool, max_jobs: int | None) -> None:
        active: dict[Future[_Outcome], Job] = {}
        next_reap = next_poll = next_heartbeat = 0.0
        accepting = True
        while True:
            self._wake.clear()
            for future, job in list(active.items()):
                if future.done():
                    del active[future]
                    self._finish(job, future.result())
                    next_poll = 0

            now = time.monotonic()
            if active and now >= next_heartbeat:
                for job in active.values():
                    self.queue.heartbeat(
                        job.id, self.worker_id, self.lease_s, lease_token=job.lease_token
                    )
                next_heartbeat = now + self.lease_s / 3

            if accepting and not self._stopping and now >= next_reap:
                self.stats.reaped += self.queue.reap_expired_leases(
                    queue=self.queue_name, limit=256
                )
                next_reap = now + min(5, self.lease_s / 2)

            capacity = self.concurrency - len(active)
            if max_jobs is not None:
                capacity = min(capacity, max_jobs - self.stats.claimed)
            if accepting and not self._stopping and capacity and now >= next_poll:
                if not active:
                    next_heartbeat = now + self.lease_s / 3
                jobs = self.queue.claim_batch(
                    self.worker_id, queue=self.queue_name, lease_s=self.lease_s, limit=capacity
                )
                self.stats.claimed += len(jobs)
                for job in jobs:
                    future = pool.submit(self._execute, job)
                    active[future] = job
                    future.add_done_callback(lambda _: self._wake.set())
                next_poll = now + self.poll_interval_s
                accepting = not once and self.stats.claimed != max_jobs

            if not active and (self._stopping or not accepting):
                return

            # Wake promptly on signals even if the queue's poll interval is long.
            deadline = time.monotonic() + 0.1
            if active:
                deadline = min(deadline, next_heartbeat)
            if accepting and not self._stopping and len(active) < self.concurrency:
                deadline = min(deadline, next_poll, next_reap)
            self._wake.wait(max(0, deadline - time.monotonic()))
