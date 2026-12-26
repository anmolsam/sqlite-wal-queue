"""Durable local job queues with SQLite WAL."""

from .models import Job, JobSpec, State, WorkerStats
from .queue import SCHEMA_VERSION, SchemaError, SQLiteQueue
from .worker import Worker

Queue = SQLiteQueue
__version__ = "0.1.0"

__all__ = [
    "SCHEMA_VERSION",
    "Job",
    "JobSpec",
    "Queue",
    "SQLiteQueue",
    "SchemaError",
    "State",
    "Worker",
    "WorkerStats",
]
