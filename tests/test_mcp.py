from __future__ import annotations

import io
import json
from pathlib import Path
from typing import Any

import pytest

from sqlite_wal_queue import Queue
from sqlite_wal_queue.mcp_server import handle_request, serve

from .test_cli import run_cli


def request(method: str, request_id: int | str = 1, **params: object) -> dict[str, Any]:
    return {"jsonrpc": "2.0", "id": request_id, "method": method, "params": params}


def tool(name: str, request_id: int | str = 1, **arguments: object) -> dict[str, Any]:
    return request("tools/call", request_id, name=name, arguments=arguments)


def dialogue(db: Path, messages: list[object], *, expose: bool = False) -> list[dict[str, Any]]:
    lines = "".join(json.dumps(m) + "\n" for m in messages)
    args = ["mcp", "--include-data"] if expose else ["mcp"]
    proc = run_cli(db, *args, stdin=lines)
    return [json.loads(item) for item in proc.stdout.splitlines()]


def content(reply: dict[str, Any]) -> Any:
    assert reply["jsonrpc"] == "2.0"
    assert reply["result"]["content"][0]["type"] == "text"
    return json.loads(reply["result"]["content"][0]["text"])


def test_stdio_discovery_and_queries(queue: Queue, db: Path) -> None:
    one, two = queue.enqueue_batch([1, 2], queue="work")
    queue.enqueue(3)
    assert queue.cancel(one)
    replies = dialogue(
        db,
        [
            request(
                "initialize",
                0,
                protocolVersion="2025-06-18",
                capabilities={},
                clientInfo={"name": "test", "version": "1"},
            ),
            {"jsonrpc": "2.0", "method": "notifications/initialized"},
            request("ping", "p"),
            request("tools/list", 2),
            tool("queue_stats", 3, queue="work"),
            tool("list_jobs", 4, queue="work", state="pending", limit=1),
            tool("get_job", "five", job_id=one),
            tool("get_job", 6, job_id=100),
        ],
    )
    assert [r["id"] for r in replies] == [0, "p", 2, 3, 4, "five", 6]
    init = replies[0]["result"]
    assert init["protocolVersion"] == "2025-06-18"
    assert init["capabilities"] == {"tools": {"listChanged": False}}
    assert init["serverInfo"]["name"] == "sqlite-wal-queue"
    assert replies[1]["result"] == {}
    tools = {t["name"]: t for t in replies[2]["result"]["tools"]}
    assert set(tools) == {"queue_stats", "list_jobs", "get_job"}
    assert all(t["annotations"]["readOnlyHint"] for t in tools.values())
    assert all(t["inputSchema"]["additionalProperties"] is False for t in tools.values())
    assert tools["get_job"]["inputSchema"]["required"] == ["job_id"]
    assert content(replies[3])["total"] == 2
    assert content(replies[3])["cancelled"] == 1
    assert [job["id"] for job in content(replies[4])] == [two]
    assert content(replies[5])["state"] == "cancelled"
    assert not replies[5]["result"]["isError"]
    assert replies[6]["result"]["isError"]
    assert content(replies[6]) == {"error": "job not found"}


def test_privacy_and_read_only_tools(queue: Queue, db: Path) -> None:
    marker = "confidential-fixture"
    leased = queue.enqueue({"value": marker}, tags=[marker], idempotency_key=marker)
    complete = queue.enqueue(2)
    error = queue.enqueue(3, max_attempts=1)
    first, _, _ = queue.claim_batch(marker, limit=3, lease_s=600)
    assert queue.ack(complete, marker, result=marker)
    assert queue.nack(error, marker, error=marker)
    before = queue.list_jobs()
    messages: list[object] = [
        tool("list_jobs"),
        tool("get_job", 2, job_id=leased),
        tool("get_job", 3, job_id=complete),
        tool("get_job", 4, job_id=error),
        tool("get_job", 5, job_id=leased, include_data=True),
        tool("cancel", 6, job_id=leased),
        tool("prune", 7, older_than_s=0),
    ]
    replies = dialogue(db, messages)
    assert len(replies) == len(messages)
    assert marker not in json.dumps(replies)
    assert marker not in repr(before)
    assert str(db) not in json.dumps(replies)
    assert "lease_token" not in json.dumps(replies)
    assert all(reply["error"]["code"] == -32602 for reply in replies[4:])
    assert queue.list_jobs() == before
    exposed = dialogue(db, messages[:4], expose=True)
    assert content(exposed[1])["payload"] == {"value": marker}
    assert content(exposed[1])["worker_id"] == marker
    assert content(exposed[2])["result"] == marker
    assert content(exposed[3])["last_error"] == marker
    assert first.lease_token is not None
    assert first.lease_token not in json.dumps(exposed)
    assert queue.list_jobs() == before


@pytest.mark.parametrize(
    ("message", "code"),
    [
        (None, -32600),
        ([], -32600),
        ({}, -32600),
        ({"id": True, "method": "ping", "jsonrpc": "2.0"}, -32600),
        ({"id": 1, "method": 1, "jsonrpc": "2.0"}, -32600),
        ({"id": 1, "method": "ping", "params": "data", "jsonrpc": "2.0"}, -32602),
        (request("unknown"), -32601),
        (request("tools/call", name="get_job", arguments=[]), -32602),
        (tool("unknown"), -32602),
        (tool("queue_stats", queue=None), -32602),
        (tool("queue_stats", include_data=True), -32602),
        (tool("list_jobs", state="complete"), -32602),
        (tool("list_jobs", limit=0), -32602),
        (tool("list_jobs", limit=201), -32602),
        (tool("list_jobs", limit=1.5), -32602),
        (tool("get_job"), -32602),
        (tool("get_job", job_id=-1), -32602),
        (tool("get_job", job_id=True), -32602),
        (tool("get_job", job_id="1"), -32602),
    ],
)
def test_invalid_messages(queue: Queue, message: object, code: int) -> None:
    response = handle_request(queue, message)
    assert response is not None
    assert response["error"]["code"] == code
    assert "result" not in response


def test_malformed_and_oversized_frames_do_not_break_stream(queue: Queue) -> None:
    ping = json.dumps(request("ping", 5)).encode()
    stream = io.BytesIO(
        b"{invalid\n" + b"\xff\n" + b"NaN\n" + b"x" * 1_100_000 + b"\n" + ping + b"\n"
    )
    sink = io.BytesIO()
    serve(queue, stdin=stream, stdout=sink)
    replies = [json.loads(line) for line in sink.getvalue().splitlines()]
    assert [r["error"]["code"] for r in replies[:-1]] == [-32700, -32700, -32700, -32600]
    assert all(r["id"] is None for r in replies[:-1])
    assert replies[-1] == {"jsonrpc": "2.0", "id": 5, "result": {}}


def test_notification_no_reply_and_version_fallback(queue: Queue) -> None:
    assert (
        handle_request(queue, {"jsonrpc": "2.0", "method": "notifications/cancelled"}) is None
    )
    response = handle_request(queue, request("initialize", protocolVersion="unknown"))
    assert response is not None
    assert response["result"]["protocolVersion"] == "2025-11-25"


def test_database_errors_are_sanitized(queue: Queue) -> None:
    queue.close()
    reply = handle_request(queue, tool("queue_stats"))
    assert reply is not None
    assert reply["error"] == {"code": -32603, "message": "Queue read failed"}
