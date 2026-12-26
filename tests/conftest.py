from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import pytest

from sqlite_wal_queue import Job, Queue, SQLiteQueue


@dataclass
class Clock:
    now: float = 10_000.0

    def __call__(self) -> float:
        return self.now

    def advance(self, delta: float) -> None:
        self.now += delta


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def db(tmp_path: Path) -> Path:
    return tmp_path / "queue.db"


@pytest.fixture
def queue(db: Path, clock: Clock) -> Iterator[SQLiteQueue]:
    with SQLiteQueue(db, clock=clock) as q:
        yield q


def require_job(queue: Queue, job_id: int) -> Job:
    job = queue.get(job_id)
    assert job is not None
    return job
