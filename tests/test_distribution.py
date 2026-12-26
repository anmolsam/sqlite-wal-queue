"""Checks for the public distribution and its privacy contract."""

from __future__ import annotations

import re
from importlib import metadata, resources
from pathlib import Path

import sqlite_wal_queue


def test_installed_distribution_has_no_runtime_requirements() -> None:
    dist = metadata.distribution("sqlite-wal-queue")
    assert dist.version == sqlite_wal_queue.__version__
    assert dist.metadata["Requires-Python"] == ">=3.10"
    assert dist.metadata["License-Expression"] == "MIT"
    requirements = dist.requires or []
    assert len(requirements) == 3
    assert all("extra ==" in dependency and "dev" in dependency for dependency in requirements)
    assert resources.files(sqlite_wal_queue).joinpath("py.typed").is_file()
    scripts = {ep.name: ep for ep in dist.entry_points if ep.group == "console_scripts"}
    assert callable(scripts["sqlite-wal-queue"].load())


def test_public_files_contain_no_local_identity_or_credentials() -> None:
    root = Path(__file__).resolve().parents[1]
    files = [
        root / name
        for name in ("LICENSE", "README.md", "pyproject.toml", ".gitignore", "MANIFEST.in")
    ]
    for folder in ("src/sqlite_wal_queue", "tests", ".github"):
        files.extend(
            path
            for path in (root / folder).rglob("*")
            if path.is_file() and "__pycache__" not in path.parts
        )
    email = re.compile(r"[\w.+-]+@[\w.-]+\.[a-z]{2,}", re.I)
    home = re.compile(r"(?:[/\\](?:users|home)[/\\]|[a-z]:\\users\\)[^/\\\s]+", re.I)
    attribution = "-".join(("co", "authored", "by"))
    credentials = re.compile(
        r"(?:\bAKIA[A-Z0-9]{16}\b|\bgh[pousr]_\w{20,}|\bsk[-][\w-]{25,}|"
        r"-{5}BEGIN [A-Z ]*PRIVATE\sKEY-{5}|\bBearer\s+[\w.-]{20,})"
    )
    for path in files:
        data = path.read_text(encoding="utf-8")
        assert not email.search(data), path.name
        assert not home.search(data), path.name
        assert str(root) not in data, path.name
        assert attribution not in data.lower(), path.name
        assert not credentials.search(data), path.name
