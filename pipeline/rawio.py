"""Immutable raw capture (§0.1).

Collectors call write_raw() with whatever the API returned, unmodified. This
module adds an envelope (when, from where, which request) and nothing else --
it never parses, reshapes, or drops payload fields.

Files are written to a temp name and atomically renamed, so a crashed or killed
collector can never leave a half-written .jsonl.gz that a later rebuild would
silently read as complete.
"""
from __future__ import annotations

import gzip
import json
import os
import socket
import tempfile
import uuid
from pathlib import Path
from typing import Any, Iterable, Iterator

from .config import RAW_DIR
from .timeutil import iso_utc, now_utc, raw_partition

SCHEMA_VERSION = 1
_HOST = socket.gethostname()


def raw_path(source: str, captured_at=None) -> Path:
    ts = captured_at or now_utc()
    stamp = ts.strftime("%Y%m%dT%H%M%SZ")
    d = RAW_DIR / source / raw_partition(ts)
    return d / f"{source}_{stamp}_{uuid.uuid4().hex[:8]}.jsonl.gz"


def write_raw(source: str, records: Iterable[dict], *, request: dict,
              captured_at=None) -> tuple[Path, int]:
    """Write one immutable gzipped JSONL file. Returns (path, n_records).

    Each line is  {"_captured_utc", "_source", "_request", "_schema", "payload"}
    where payload is the API object verbatim.
    """
    ts = captured_at or now_utc()
    out = raw_path(source, ts)
    out.parent.mkdir(parents=True, exist_ok=True)
    envelope_ts = iso_utc(ts)

    fd, tmp = tempfile.mkstemp(dir=str(out.parent), suffix=".tmp")
    os.close(fd)
    n = 0
    try:
        with gzip.open(tmp, "wt", encoding="utf-8", newline="\n") as fh:
            for rec in records:
                fh.write(json.dumps({
                    "_captured_utc": envelope_ts,
                    "_source": source,
                    "_host": _HOST,
                    "_schema": SCHEMA_VERSION,
                    "_request": request,
                    "payload": rec,
                }, separators=(",", ":"), ensure_ascii=False))
                fh.write("\n")
                n += 1
        os.replace(tmp, out)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise
    return out, n


def iter_raw(source: str, since_date: str | None = None) -> Iterator[dict]:
    """Stream every raw envelope for a source, oldest partition first.

    Skips *.tmp leftovers by construction (they are never named .jsonl.gz) and
    tolerates a truncated final file by reporting it rather than dying, because
    a rebuild must be able to proceed over a collector that was killed mid-write
    on a machine without atomic rename.
    """
    base = RAW_DIR / source
    if not base.exists():
        return
    for day in sorted(p for p in base.iterdir() if p.is_dir()):
        if since_date and day.name < since_date:
            continue
        for f in sorted(day.glob(f"{source}_*.jsonl.gz")):
            try:
                with gzip.open(f, "rt", encoding="utf-8") as fh:
                    for line in fh:
                        line = line.strip()
                        if line:
                            yield json.loads(line)
            except (EOFError, gzip.BadGzipFile, json.JSONDecodeError) as exc:
                print(f"WARN: truncated/corrupt raw file {f}: {exc}", flush=True)


def raw_glob(source: str) -> str:
    """A DuckDB-friendly glob for read_json_auto()."""
    return str(RAW_DIR / source / "*" / f"{source}_*.jsonl.gz").replace("\\", "/")
