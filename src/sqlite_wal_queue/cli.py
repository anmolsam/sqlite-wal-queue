"""Command line interface. Normal output is JSON. Diagnostics go to stderr."""

from __future__ import annotations

import argparse
import importlib
import json
import sqlite3
import sys
from collections.abc import Sequence
from dataclasses import asdict
from datetime import datetime

from . import __version__
from .mcp_server import serve
from .models import STATES
from .queue import SchemaError, SQLiteQueue
from .worker import Handler, Worker


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="sqlite-wal-queue", description=__doc__, allow_abbrev=False
    )
    parser.add_argument("--version", action="version", version=__version__)
    parser.add_argument("--db", default="jobs.db", help="SQLite file (default jobs.db)")
    commands = parser.add_subparsers(dest="command", required=True)

    def command(name: str, help_text: str, *, queue: bool = False) -> argparse.ArgumentParser:
        sub = commands.add_parser(name, help=help_text, allow_abbrev=False)
        sub.add_argument("--db", default=argparse.SUPPRESS, help="SQLite file")
        if queue:
            sub.add_argument("--queue", help="restrict to one named queue")
        return sub

    enqueue = command("enqueue", "enqueue a JSON payload", queue=True)
    enqueue.set_defaults(queue="default")
    payload = enqueue.add_mutually_exclusive_group(required=True)
    payload.add_argument("json", nargs="?", help="JSON payload or - to read stdin")
    payload.add_argument("--payload", help="JSON payload or - to read stdin")
    enqueue.add_argument("--priority", type=int, default=0)
    schedule = enqueue.add_mutually_exclusive_group()
    schedule.add_argument("--delay-s", "--delay", type=float, default=0)
    schedule.add_argument(
        "--run-at", help="Unix timestamp or ISO 8601 date and time with offset"
    )
    enqueue.add_argument("--max-attempts", type=int, default=3)
    enqueue.add_argument("--idempotency-key")
    enqueue.add_argument("--tags", help="JSON object or array of strings")

    command("stats", "count jobs by state and availability", queue=True)
    inspect = command("inspect", "show a job including payload, result and error")
    inspect.add_argument("job_id", type=int)
    listing = command("list", "list newest jobs first", queue=True)
    listing.add_argument("--state", choices=STATES)
    listing.add_argument("--limit", type=int, default=100)
    listing.add_argument(
        "--include-data", action="store_true", help="include sensitive job data"
    )
    cancel = command("cancel", "cancel pending or leased work")
    cancel.add_argument("job_id", type=int)

    requeue = command("dlq-requeue", "reset and requeue dead letters", queue=True)
    target = requeue.add_mutually_exclusive_group(required=True)
    target.add_argument("job_id", type=int, nargs="?")
    target.add_argument("--all", action="store_true", help="all matching dead letters")
    requeue.add_argument("--delay-s", type=float, default=0)
    purge = command("dlq-purge", "delete dead letters permanently", queue=True)
    purge.add_argument("--older-than-s", "--older-than", type=float, required=True)
    reap = command("reap", "recover expired leases", queue=True)
    reap.add_argument("--limit", type=int)
    prune = command("prune", "delete old succeeded and cancelled jobs", queue=True)
    prune.add_argument("--older-than-s", "--older-than", type=float, required=True)

    worker = command("worker", "run an importable Python handler", queue=True)
    worker.set_defaults(queue="default")
    worker.add_argument("handler", metavar="MODULE:CALLABLE")
    worker.add_argument("--worker-id")
    worker.add_argument("--concurrency", type=int, default=1)
    worker.add_argument("--lease-s", type=float, default=30)
    worker.add_argument("--poll-interval-s", type=float, default=0.25)
    worker.add_argument(
        "--timeout-s", type=float, help="use a separate process with a time limit"
    )
    worker.add_argument("--backoff-s", type=float, help="override exponential retry delay")
    worker.add_argument("--once", action="store_true", help="process up to one batch then exit")
    worker.add_argument("--max-jobs", type=int, help="exit after this many attempts")

    mcp = command("mcp", "serve read-only MCP tools over stdio")
    mcp.add_argument("--include-data", action="store_true", help="expose sensitive job data")
    return parser


def _handler(reference: str) -> Handler:
    module, separator, name = reference.partition(":")
    if not separator or not module or not name.isidentifier():
        raise ValueError("expected an importable module:callable")
    try:
        handler: Handler = getattr(importlib.import_module(module), name)
    except (ImportError, AttributeError) as exc:
        raise ValueError("cannot import handler") from exc
    if not callable(handler):
        raise ValueError("handler must be callable")
    return handler


def _run_at(value: str | None) -> float | datetime | None:
    if value is None:
        return None
    try:
        return float(value)
    except ValueError:
        try:
            return datetime.fromisoformat(
                value.removesuffix("Z") + ("+00:00" if value.endswith("Z") else "")
            )
        except ValueError as exc:
            raise ValueError("invalid --run-at timestamp") from exc


def _execute(queue: SQLiteQueue, args: argparse.Namespace) -> object:
    if args.command == "enqueue":
        raw = args.payload if args.payload is not None else args.json
        payload = json.loads(sys.stdin.read() if raw == "-" else raw)
        job_id = queue.enqueue(
            payload,
            queue=args.queue,
            priority=args.priority,
            delay_s=args.delay_s,
            run_at=_run_at(args.run_at),
            max_attempts=args.max_attempts,
            idempotency_key=args.idempotency_key,
            tags=json.loads(args.tags) if args.tags is not None else None,
        )
        return {"job_id": job_id}
    if args.command == "stats":
        return queue.stats(args.queue)
    if args.command == "inspect":
        job = queue.get(args.job_id)
        if job is None:
            raise LookupError("job not found")
        return job.to_dict()
    if args.command == "list":
        jobs = queue.list_jobs(state=args.state, queue=args.queue, limit=args.limit)
        return [job.to_dict(include_data=args.include_data) for job in jobs]
    if args.command == "cancel":
        return {"cancelled": queue.cancel(args.job_id)}
    if args.command == "dlq-requeue":
        return {
            "requeued": queue.requeue_dlq(args.job_id, queue=args.queue, delay_s=args.delay_s)
        }
    if args.command == "dlq-purge":
        return {"purged": queue.purge_dlq(queue=args.queue, older_than_s=args.older_than_s)}
    if args.command == "reap":
        return {"reaped": queue.reap_expired_leases(queue=args.queue, limit=args.limit)}
    if args.command == "prune":
        return {"pruned": queue.prune(args.older_than_s, queue=args.queue)}
    if args.command == "worker":
        worker = Worker(
            queue,
            _handler(args.handler),
            queue_name=args.queue,
            worker_id=args.worker_id,
            concurrency=args.concurrency,
            lease_s=args.lease_s,
            poll_interval_s=args.poll_interval_s,
            timeout_s=args.timeout_s,
            backoff_s=args.backoff_s,
        )
        return asdict(worker.run(once=args.once, max_jobs=args.max_jobs))
    raise ValueError("unknown command")


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        with SQLiteQueue(args.db, read_only=args.command == "mcp") as queue:
            if args.command == "mcp":
                serve(queue, include_data=args.include_data)
            else:
                print(json.dumps(_execute(queue, args), allow_nan=False))
    except (json.JSONDecodeError, RecursionError):
        print("invalid JSON", file=sys.stderr)
        return 2
    except (ValueError, OverflowError) as exc:
        print(str(exc), file=sys.stderr)
        return 2
    except (SchemaError, LookupError) as exc:
        print(str(exc), file=sys.stderr)
        return 1
    except sqlite3.Error:
        print("database operation failed", file=sys.stderr)
        return 1
    except BrokenPipeError:
        return 1
    return 0
