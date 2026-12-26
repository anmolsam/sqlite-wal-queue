"""Importable handlers for process and CLI tests."""

from __future__ import annotations

import os
import time
from pathlib import Path

from sqlite_wal_queue import Job


def double(job: Job) -> int:
    return int(job.payload) * 2


def fail(job: Job) -> None:
    raise RuntimeError("sensitive-exception-detail")


def block(job: Job) -> str:
    directory = Path(job.payload)
    (directory / "started").touch()
    deadline = time.monotonic() + 12
    while not (directory / "release").exists():
        if time.monotonic() >= deadline:
            raise TimeoutError
        time.sleep(0.01)
    (directory / "finished").touch()
    return "drained"


def hang(job: Job) -> None:
    path = Path(job.payload)
    path.write_text(str(os.getpid()))
    time.sleep(60)
    path.with_suffix(".late").touch()


def crash(job: Job) -> None:
    os._exit(12)


def large(job: Job) -> str:
    return "x" * 500_000


def invalid(job: Job) -> object:
    return object()
