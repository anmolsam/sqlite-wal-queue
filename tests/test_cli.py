from __future__ import annotations

import json
import subprocess
import sys
import sysconfig
from pathlib import Path
from typing import Any

import pytest

from sqlite_wal_queue import Queue, __version__

from .conftest import Clock, require_job


def run_cli(
    db: Path, *args: str, stdin: str = "", expected: int = 0, console: bool = False
) -> subprocess.CompletedProcess[str]:
    if console:
        exe = Path(sysconfig.get_path("scripts")) / "sqlite-wal-queue"
        command = [str(exe), *args, "--db", str(db)]
    else:
        command = [sys.executable, "-m", "sqlite_wal_queue", "--db", str(db), *args]
    proc = subprocess.run(command, text=True, input=stdin, capture_output=True, timeout=15)
    assert proc.returncode == expected, proc.stderr
    if expected == 0:
        assert proc.stderr == ""
    else:
        assert proc.stderr
        assert not proc.stdout
        assert "Traceback" not in proc.stderr
        assert str(db) not in proc.stderr
    return proc


def output(db: Path, *args: str, stdin: str = "", console: bool = False) -> Any:
    return json.loads(run_cli(db, *args, stdin=stdin, console=console).stdout)


def test_installed_script_module_enqueue_stats_inspect_list(db: Path) -> None:
    assert run_cli(db, "--version").stdout.strip() == __version__
    assert "dlq-requeue" in run_cli(db, "--help").stdout
    first = output(
        db,
        "enqueue",
        '{"value":"example"}',
        "--priority",
        "5",
        "--queue",
        "report",
        "--max-attempts",
        "7",
        "--idempotency-key",
        "unique",
        "--tags",
        '["daily"]',
        console=True,
    )["job_id"]
    assert output(
        db, "enqueue", "--payload", "true", "--idempotency-key", "unique", "--queue", "report"
    ) == {"job_id": first}
    second = output(db, "enqueue", "-", "--delay-s", "600", stdin='[1,"second"]')["job_id"]
    assert first != second
    stats = output(db, "stats", console=True)
    assert stats["total"] == 2
    assert stats["ready"] == stats["scheduled"] == 1
    assert output(db, "stats", "--queue", "report")["total"] == 1
    detail = output(db, "inspect", str(first))
    assert detail["payload"] == {"value": "example"}
    assert detail["priority"] == 5
    assert detail["tags"] == ["daily"]
    assert detail["max_attempts"] == 7
    assert detail["idempotency_key"] == "unique"
    assert "lease_token" not in detail
    listing = output(db, "list", "--queue", "report", "--state", "pending")
    assert [item["id"] for item in listing] == [first]
    assert "payload" not in listing[0]
    assert "idempotency_key" not in listing[0]
    assert "tags" not in listing[0]
    assert output(db, "list", "--limit", "1", "--include-data")[0]["payload"] == [1, "second"]


def test_absolute_schedule_and_maintenance(db: Path, clock: Clock) -> None:
    future = output(db, "enqueue", "1", "--run-at", "2100-01-01T00:00:00Z")["job_id"]
    assert output(db, "inspect", str(future))["run_at"] == 4102444800
    assert output(db, "cancel", str(future)) == {"cancelled": True}
    with Queue(db, clock=clock) as q:
        dead, leased, other = q.enqueue_batch([1, 2, 3], max_attempts=1)
        assert len(q.claim_batch("w", lease_s=2, limit=3)) == 3
        assert q.nack(dead, "w")
        assert q.nack(other, "w")
    assert output(db, "reap") == {"reaped": 1}
    assert output(db, "inspect", str(leased))["state"] == "dlq"
    assert output(db, "prune", "--older-than-s", "0") == {"pruned": 1}
    assert output(db, "dlq-requeue", str(dead)) == {"requeued": 1}
    assert output(db, "dlq-requeue", "--all", "--queue", "missing") == {"requeued": 0}
    assert output(db, "inspect", str(dead))["attempts"] == 0
    assert output(db, "dlq-purge", "--older-than-s", "0") == {"purged": 2}
    assert output(db, "stats")["total"] == 1


def test_worker_command_and_process_timeout_flag(db: Path) -> None:
    with Queue(db) as q:
        ids = q.enqueue_batch([1, 2], queue="numbers")
    stats = output(
        db,
        "worker",
        "tests.handlers:double",
        "--once",
        "--queue",
        "numbers",
        "--concurrency",
        "2",
        "--timeout-s",
        "6",
    )
    assert stats == dict(claimed=2, failed=0, succeeded=2, timed_out=0, lost_leases=0, reaped=0)
    with Queue(db) as q:
        assert [require_job(q, i).result for i in ids] == [2, 4]


@pytest.mark.parametrize(
    ("args", "status"),
    [
        (["enqueue", "{private-input"], 2),
        (["enqueue", "NaN"], 2),
        (["enqueue", "[]", "--delay-s", "-1"], 2),
        (["enqueue", "1", "--run-at", "not-a-date"], 2),
        (["enqueue", "1", "--run-at", "1", "--delay-s", "1"], 2),
        (["enqueue", "1", "--tags", "1"], 2),
        (["inspect", "1"], 1),
        (["dlq-requeue"], 2),
        (["list", "--limit", "0"], 2),
        (["prune", "--older-than-s", "-1"], 2),
        (["worker", "missing_module:handler", "--once"], 2),
        (["worker", "tests.handlers", "--once"], 2),
    ],
)
def test_bad_input_has_nonzero_status_and_no_traceback(
    db: Path, args: list[str], status: int
) -> None:
    proc = run_cli(db, *args, expected=status)
    assert "private-input" not in proc.stderr
    with Queue(db) as q:
        assert q.stats()["total"] == 0


def test_mcp_will_not_create_a_database(db: Path) -> None:
    run_cli(db, "mcp", expected=1)
    assert not db.exists()
