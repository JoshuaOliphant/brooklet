# ABOUTME: Owns the data-NNNN.jsonl segment-file naming convention for local topics
# ABOUTME: Single source of truth shared by the producer (stream) and consumer

import os
import re
from pathlib import Path

# Local topics store events in zero-padded, monotonically numbered segment
# files (e.g. data-0003.jsonl). This module is the only place that knows that
# convention — the producer that writes segments and the consumer that reads
# them both go through here so the format can never drift between the two.

GLOB = "data-*.jsonl"
_SEGMENT_RE = re.compile(r"data-(\d+)\.jsonl$")


def filename(number: int) -> str:
    """Return the segment filename for a given segment number (zero-padded)."""
    return f"data-{number:04d}.jsonl"


def parse_number(filepath: str) -> int | None:
    """Extract the segment number from a data-NNNN.jsonl path.

    Returns None for files that don't follow the segment naming convention.
    """
    m = _SEGMENT_RE.search(filepath)
    return int(m.group(1)) if m else None


def list_segments(topic_dir: Path) -> list[Path]:
    """Return the numbered segment files under a topic dir, oldest first."""
    numbered = [p for p in topic_dir.glob(GLOB) if parse_number(p.name) is not None]
    return sorted(numbered, key=lambda p: parse_number(p.name))


def ends_cleanly(segment: Path) -> bool:
    """Tell whether the next event can start right at the end of a segment."""
    with open(segment, "rb") as f:
        if f.seek(0, os.SEEK_END) == 0:
            return True
        f.seek(-1, os.SEEK_END)
        return f.read(1) == b"\n"


def glob_pattern(topic_dir: Path) -> str:
    """Return the glob pattern matching every segment file under a topic dir."""
    return str(topic_dir / GLOB)
