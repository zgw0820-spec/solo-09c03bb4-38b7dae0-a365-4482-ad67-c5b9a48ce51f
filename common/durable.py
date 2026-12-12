"""Low-write-amplification durable persistence helpers.

The original platform rewrote the *entire* growing JSON state file
(``state.json`` / ``db_state.json``) on every accepted request.  In the
repeated alloc/reject/free loop the registry and dedup sets grow with every
round, so each rewrite wrote O(history) bytes and the total bytes hit the disk
were quadratic in the number of rounds (tens of MiB for 80 rounds).

This module provides the two primitives used by the redesigned stores:

* :func:`atomic_json_write` - crash-safe replacement for a *small* snapshot /
  control file (``tmp`` file + fsync + atomic ``rename``);
* :func:`append_jsonl` / :func:`load_jsonl` - an append-only JSONL WAL /
  registry where every request contributes one small, fsynced record.  Total
  written bytes therefore grow linearly with the workload and a ``kill -9``
  can never leave a torn canonical file.

Only the Python standard library is used.
"""

from __future__ import annotations

import json
import os
from typing import Any, Iterator


def fsync_directory(path: str) -> None:
    """Best-effort fsync of a directory so a rename is durable."""
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        # Some filesystems (notably certain overlay/container mounts) reject
        # directory fsync; the file fsync above is the important part.
        pass
    finally:
        os.close(fd)


def atomic_json_write(path: str, obj: Any, *, fsync_dir: bool = True) -> int:
    """Write ``obj`` as JSON to ``path`` via a temp file + atomic replace.

    Returns the number of payload bytes written to the temporary file
    (i.e. the bytes a write-meter would attribute to this overwrite).
    """
    directory = os.path.dirname(os.path.abspath(path))
    os.makedirs(directory, exist_ok=True)
    tmp = path + ".tmp"
    payload = json.dumps(obj, ensure_ascii=False, default=str)
    data = payload.encode("utf-8")
    with open(tmp, "wb") as fh:
        fh.write(data)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)
    if fsync_dir:
        fsync_directory(directory)
    return len(data)


def append_jsonl(path: str, record: dict[str, Any], *, fsync: bool = True) -> int:
    """Append one JSON line (plus newline) to ``path``.

    The record is serialized once and written in a single ``write`` call;
    ``flush`` + ``fsync`` make an acknowledged record survive ``kill -9``.
    Returns the number of bytes appended.
    """
    directory = os.path.dirname(os.path.abspath(path))
    if directory:
        os.makedirs(directory, exist_ok=True)
    line = json.dumps(record, ensure_ascii=False, default=str) + "\n"
    data = line.encode("utf-8")
    with open(path, "ab") as fh:
        fh.write(data)
        fh.flush()
        if fsync:
            os.fsync(fh.fileno())
    return len(data)


def iter_jsonl(path: str, *, heal_tail: bool = False) -> Iterator[dict[str, Any]]:
    """Yield parsed JSON records from a JSONL file in order.

    A corrupt / partially-written trailing line (possible only if a process
    is killed mid-write) is skipped; with ``heal_tail=True`` the file is
    truncated at the start of that bad final line so subsequent appends stay
    framed.  Earlier corrupt lines are skipped without modifying the file.
    """
    if not os.path.exists(path):
        return
    mode = "r+b" if heal_tail else "rb"
    with open(path, mode) as fh:
        while True:
            start = fh.tell()
            raw = fh.readline()
            if not raw:
                break
            if not raw.strip():
                continue
            try:
                record = json.loads(raw.decode("utf-8"))
            except (json.JSONDecodeError, UnicodeDecodeError):
                if heal_tail:
                    try:
                        fh.seek(start)
                        fh.truncate()
                        fh.flush()
                        os.fsync(fh.fileno())
                    except OSError:
                        pass
                    print(f"[durable] healed corrupt tail in {path} at offset {start}",
                          flush=True)
                continue
            if isinstance(record, dict):
                yield record


def load_jsonl(path: str, *, heal_tail: bool = False) -> list[dict[str, Any]]:
    return list(iter_jsonl(path, heal_tail=heal_tail))
