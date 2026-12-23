# ABOUTME: Sequence number sidecar cache for O(1) next-seq lookups
# ABOUTME: Stores {"next_seq": N} in .brooklet/seq/<topic>.json with crash recovery

import json
import os
from collections.abc import Iterator, Sequence
from pathlib import Path

from brooklet.core.envelope import is_valid_seq
from brooklet.core.types import Event
from brooklet.storage.atomic import atomic_write_text


def _sidecar_path(brooklet_dir: Path, topic: str) -> Path:
    """Build the sidecar file path for a topic.

    Sanitizes '/' in topic names to '--' for safe filenames.
    """
    safe_topic = topic.replace("/", "--")
    return brooklet_dir / "seq" / f"{safe_topic}.json"


def read_next_seq(brooklet_dir: Path, topic: str) -> int | None:
    """Read cached next_seq from the sidecar file.

    Returns the cached next_seq value, or None if the sidecar is missing
    or corrupt. A None result means the caller must derive the value from
    the data files using derive_next_seq().
    """
    path = _sidecar_path(brooklet_dir, topic)
    if not path.exists():
        return None

    try:
        data = json.loads(path.read_text())
        return int(data["next_seq"])
    except (json.JSONDecodeError, KeyError, TypeError, ValueError):
        return None


def write_next_seq(brooklet_dir: Path, topic: str, next_seq: int) -> None:
    """Write next_seq to the sidecar cache atomically.

    Crash-safe via atomic_write_text. Creates .brooklet/seq/ if it doesn't exist.
    """
    path = _sidecar_path(brooklet_dir, topic)
    atomic_write_text(path, json.dumps({"next_seq": next_seq}))


def read_lines_backward(path: Path, block_bytes: int = 65_536) -> Iterator[bytes]:
    """Yield a file's lines from last to first, reading blocks from its end."""
    with open(path, "rb") as f:
        position = f.seek(0, os.SEEK_END)
        if position == 0:
            return

        f.seek(position - 1)
        if f.read(1) == b"\n":
            position -= 1

        partial_line = b""
        while position > 0:
            block_start = max(0, position - block_bytes)
            f.seek(block_start)
            block = f.read(position - block_start)
            partial_line, *lines = (block + partial_line).split(b"\n")
            yield from reversed(lines)
            position = block_start

        yield partial_line


def _parse_event(line: bytes) -> Event | None:
    """Parse one JSONL line, or return None if it is not a JSON object."""
    try:
        event = json.loads(line.decode(errors="replace"))
    except json.JSONDecodeError:
        return None
    return event if isinstance(event, dict) else None


def derive_next_seq(data_paths: Sequence[Path]) -> int:
    """Derive next_seq from a topic's JSONL files, given oldest first.

    Scans backward to the newest event with a valid _seq. Events without one
    count the way SeqTracker numbers them on read: every line up to the last
    event takes a number, including blank and corrupt lines between events.
    Corrupt or blank lines after the last event are ignored.

    Returns 1 if there are no events.
    """
    unnumbered = 0
    for path in reversed(data_paths):
        for line in read_lines_backward(path):
            event = _parse_event(line)
            if event is not None and is_valid_seq(event.get("_seq")):
                return event["_seq"] + unnumbered + 1
            if event is not None or unnumbered:
                unnumbered += 1

    return unnumbered + 1
