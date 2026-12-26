"""Read-only Model Context Protocol tools over newline-delimited JSON-RPC stdio."""

from __future__ import annotations

import json
import sqlite3
import sys
from typing import Any, BinaryIO, NoReturn

from . import __version__
from .models import STATES, _integer, _name
from .queue import SQLiteQueue

_PROTOCOLS = ("2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05")
_MAX_LINE = 1024 * 1024
_MAX_JOBS = 200
_QUEUE = {"type": "string", "minLength": 1}


def _tool(
    name: str, description: str, properties: dict[str, Any], required: tuple[str, ...] = ()
) -> dict[str, Any]:
    return {
        "name": name,
        "description": description,
        "inputSchema": {
            "type": "object",
            "properties": properties,
            "required": list(required),
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": True, "openWorldHint": False},
    }


_TOOLS = {
    tool["name"]: tool
    for tool in [
        _tool(
            "queue_stats",
            "Count jobs and expired leases, optionally by queue.",
            {"queue": _QUEUE},
        ),
        _tool(
            "list_jobs",
            "List the newest jobs, optionally filtered by state and queue.",
            {
                "queue": _QUEUE,
                "state": {"type": "string", "enum": list(STATES)},
                "limit": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": _MAX_JOBS,
                    "default": 100,
                },
            },
        ),
        _tool(
            "get_job",
            "Inspect one job by ID.",
            {"job_id": {"type": "integer", "minimum": 1}},
            ("job_id",),
        ),
    ]
}


def _error(request_id: object, code: int, message: str) -> dict[str, Any]:
    return {"jsonrpc": "2.0", "id": request_id, "error": {"code": code, "message": message}}


def _tool_result(value: object, *, error: bool = False) -> dict[str, Any]:
    return {
        "content": [{"type": "text", "text": json.dumps(value, allow_nan=False)}],
        "isError": error,
    }


def _call(queue: SQLiteQueue, params: dict[str, Any], include_data: bool) -> dict[str, Any]:
    name = params.get("name")
    args = params.get("arguments", {})
    if not isinstance(name, str) or name not in _TOOLS or not isinstance(args, dict):
        raise ValueError
    schema = _TOOLS[name]["inputSchema"]
    if args.keys() - schema["properties"].keys() or not args.keys() >= set(schema["required"]):
        raise ValueError
    queue_name = _name(args["queue"], "queue") if "queue" in args else None
    if name == "queue_stats":
        return _tool_result(queue.stats(queue_name))
    if name == "list_jobs":
        limit = _integer(args.get("limit", 100), "limit", maximum=_MAX_JOBS)
        if "state" in args and args["state"] not in STATES:
            raise ValueError
        jobs = queue.list_jobs(state=args.get("state"), queue=queue_name, limit=limit)
        return _tool_result([job.to_dict(include_data=include_data) for job in jobs])
    job = queue.get(_integer(args["job_id"], "job_id"))
    if job is None:
        return _tool_result({"error": "job not found"}, error=True)
    return _tool_result(job.to_dict(include_data=include_data))


def handle_request(
    queue: SQLiteQueue, request: object, *, include_data: bool = False
) -> dict[str, Any] | None:
    """Handle one message. Valid notifications never receive a response."""
    if not isinstance(request, dict) or request.get("jsonrpc") != "2.0":
        return _error(None, -32600, "Invalid Request")
    method = request.get("method")
    if not isinstance(method, str):
        return _error(None, -32600, "Invalid Request")
    if "id" not in request:
        return None
    request_id = request["id"]
    if isinstance(request_id, bool) or not isinstance(request_id, (int, str)):
        return _error(None, -32600, "Invalid Request")
    params = request.get("params", {})
    if not isinstance(params, dict):
        return _error(request_id, -32602, "Invalid params")
    result: dict[str, Any]
    if method == "initialize":
        version = params.get("protocolVersion")
        result = {
            "protocolVersion": version if version in _PROTOCOLS else _PROTOCOLS[0],
            "serverInfo": {"name": "sqlite-wal-queue", "version": __version__},
            "capabilities": {"tools": {"listChanged": False}},
        }
    elif method == "ping":
        result = {}
    elif method == "tools/list":
        result = {"tools": list(_TOOLS.values())}
    elif method == "tools/call":
        try:
            result = _call(queue, params, include_data)
        except (TypeError, ValueError, OverflowError):
            return _error(request_id, -32602, "Invalid tool name or arguments")
        except (sqlite3.Error, RecursionError):
            return _error(request_id, -32603, "Queue read failed")
    else:
        return _error(request_id, -32601, "Method not found")
    return {"jsonrpc": "2.0", "id": request_id, "result": result}


def _invalid_constant(value: str) -> NoReturn:
    raise ValueError("invalid JSON number")


def serve(
    queue: SQLiteQueue,
    *,
    include_data: bool = False,
    stdin: BinaryIO | None = None,
    stdout: BinaryIO | None = None,
) -> None:
    """Serve until EOF. Each request is limited to one MiB, including the newline."""
    source = sys.stdin.buffer if stdin is None else stdin
    sink = sys.stdout.buffer if stdout is None else stdout
    response: dict[str, Any] | None
    while line := source.readline(_MAX_LINE + 1):
        if len(line) > _MAX_LINE:
            while line and not line.endswith(b"\n"):
                line = source.readline(_MAX_LINE + 1)
            response = _error(None, -32600, "Request too large")
        else:
            try:
                request = json.loads(line.decode("utf-8"), parse_constant=_invalid_constant)
            except (ValueError, RecursionError):
                response = _error(None, -32700, "Parse error")
            else:
                response = handle_request(queue, request, include_data=include_data)
        if response is not None:
            sink.write(json.dumps(response, allow_nan=False).encode() + b"\n")
            sink.flush()
