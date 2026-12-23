# ABOUTME: Stream orchestrator — main entry point for brooklet operations
# ABOUTME: Coordinates registry, consumer, and offset modules into a unified API

import glob as glob_module
import logging
from collections.abc import Callable, Iterator
from pathlib import Path

from brooklet.contrib import otel
from brooklet.core.consumer import Consumer
from brooklet.core.envelope import SeqTracker, serialize
from brooklet.core.types import Event, Mode
from brooklet.storage import segments
from brooklet.storage.locking import topic_lock
from brooklet.storage.names import validate_safe_name
from brooklet.storage.registry import Registry
from brooklet.storage.sidecar import derive_next_seq, read_next_seq, write_next_seq

logger = logging.getLogger("brooklet")


class Stream:
    """A brooklet stream directory for registering sources and consuming events.

    Manages the .brooklet/ metadata directory, source registry, and consumer
    creation. This is the primary API surface — most users interact with
    brooklet through this class (via brooklet.open()).
    """

    def __init__(self, path: str | Path) -> None:
        self._path = Path(path).resolve()
        self._brooklet_dir = self._path / ".brooklet"
        self._offsets_dir = self._brooklet_dir / "offsets"

        # Create metadata directories
        self._brooklet_dir.mkdir(parents=True, exist_ok=True)
        self._offsets_dir.mkdir(exist_ok=True)

        self._registry = Registry(self._brooklet_dir)

    def register(self, name: str, path: str, mode: Mode) -> None:
        """Register an external JSONL path as a named topic.

        Args:
            name: Topic name for consumers to reference.
            path: Filesystem path or glob pattern.
            mode: Either "single-file" or "glob".
        """
        self._registry.register(name, path, mode)

    def _active_segment(self, topic_dir: Path, max_segment_bytes: int) -> Path:
        """Return the segment to append to, starting the next one if it is full.

        Reads the directory on every call because another Stream may have
        appended or rotated. The caller must hold the topic lock.

        A legacy bare data.jsonl is archived as data-0000.jsonl, and writing
        starts in data-0001.jsonl.
        """
        existing = segments.list_segments(topic_dir)
        if existing:
            newest = existing[-1]
            if newest.stat().st_size < max_segment_bytes:
                return newest
            number = segments.parse_number(newest.name) + 1
        else:
            bare = topic_dir / "data.jsonl"
            if bare.exists():
                bare.rename(topic_dir / segments.filename(0))
            number = 1

        active = topic_dir / segments.filename(number)
        active.touch()
        return active

    def produce(
        self,
        topic: str,
        event: dict,
        source: str | None = None,
        max_segment_bytes: int = 10_000_000,
    ) -> None:
        """Produce an event to a local topic using segment rotation.

        Creates the topic directory and auto-registers it on first write.
        Envelope fields (_ts, _seq, _src) are injected automatically.
        Segments are rotated when the active segment exceeds max_segment_bytes.

        Args:
            topic: Topic name. Supports path-style nesting (e.g. "scout/stats").
            event: Event payload as a dict.
            source: Optional producer identifier for _src field.
            max_segment_bytes: Rotate to a new segment when active file exceeds
                this size in bytes.

        Raises:
            TypeError: If event is not a dict.
            ValueError: If topic name is absolute, contains path traversal or
                unsafe characters, or collides with an external registered source.
            BrookletWriteLockError: If another process holds the write lock.
        """
        with otel.tracer.start_as_current_span("produce") as span:
            span.set_attribute("brooklet.topic", topic)

            if not isinstance(event, dict):
                msg = f"event must be a dict, got {type(event).__name__}"
                raise TypeError(msg)

            validate_safe_name(topic, "topic name")

            # Check namespace collision with external sources
            if self._registry.is_external(topic):
                msg = f"topic {topic!r} is already registered as an external source"
                raise ValueError(msg)

            topic_dir = self._path / topic
            topic_dir.mkdir(parents=True, exist_ok=True)

            # Acquire exclusive write lock for this topic
            with topic_lock(self._brooklet_dir, topic):
                active_path = self._active_segment(topic_dir, max_segment_bytes)

                # Get next_seq from sidecar, re-derive if missing or stale
                next_seq = read_next_seq(self._brooklet_dir, topic)
                if next_seq is None:
                    next_seq = derive_next_seq(active_path)
                else:
                    # Verify sidecar against active segment; re-derive if stale
                    derived = derive_next_seq(active_path)
                    if derived > next_seq:
                        next_seq = derived

                # Serialize with envelope and append to the active segment
                line = serialize(dict(event), seq=next_seq, source=source)
                with open(active_path, "a") as f:
                    f.write(line)

                # Update sidecar cache
                write_next_seq(self._brooklet_dir, topic, next_seq + 1)

            # Auto-register with glob pattern in the unified namespace
            self._registry.register_local(topic, segments.glob_pattern(topic_dir), mode="glob")
            otel.meter.create_counter(
                "brooklet.events_produced", description="Total events produced"
            ).add(1, {"topic": topic})

    def consume(self, topic: str, group: str, follow: bool = False) -> Consumer:
        """Create a consumer iterator for a registered topic.

        Args:
            topic: Registered topic name.
            group: Consumer group name for independent offset tracking.
            follow: If True, tail for new events (single-file and glob modes).

        Returns:
            A Consumer iterator yielding event dicts with envelope fields.

        Raises:
            KeyError: If the topic is not registered.
        """
        source = self._registry.get(topic)
        return Consumer(
            path=source["path"],
            mode=source["mode"],
            group=group,
            topic=topic,
            offsets_dir=self._offsets_dir,
            source=topic,
            follow=follow,
        )

    def read(
        self,
        topic: str,
        on_read_error: Callable[[str, OSError | UnicodeDecodeError], None] | None = None,
    ) -> Iterator[Event]:
        """Yield every event from a topic without advancing any consumer offset.

        A read-only full scan: unlike consume(), it tracks no offset and can be
        called repeatedly to re-read the same events from the start. Envelope
        fields are injected the same way — a topic-monotonic _seq set at produce
        time is preserved, while legacy/external lines without one get a
        high-water-mark fallback (see SeqTracker).

        Args:
            topic: Registered topic name.
            on_read_error: Optional callback invoked as ``(filepath, error)`` when
                a backing file cannot be read or decoded (OSError or a
                UnicodeDecodeError from non-UTF-8 content). Defaults to logging a
                warning. The file is skipped either way, so one unreadable segment
                never aborts the scan.

        Yields:
            Event dicts with envelope fields.

        Raises:
            KeyError: If the topic is not registered.
        """
        source = self._registry.get(topic)
        if source["mode"] == "glob":
            paths = sorted(glob_module.glob(source["path"]))
        else:
            paths = [source["path"]]

        # One tracker spans every segment so fallback _seq stays monotonic across
        # files — the same contract Consumer holds for a topic's whole read.
        tracker = SeqTracker(source=topic)
        for fp in paths:
            try:
                with open(fp) as f:
                    for line in f:
                        event = tracker.wrap(line)
                        if event is not None:
                            yield event
            except (OSError, UnicodeDecodeError) as e:
                # OSError: missing/unreadable file. UnicodeDecodeError: the file
                # exists but holds non-UTF-8 bytes — surfaced lazily by the line
                # iterator. Both skip the file rather than aborting the whole scan.
                if on_read_error is not None:
                    on_read_error(fp, e)
                else:
                    logger.warning("Cannot read %s (topic=%s): %s", fp, topic, e)

    def topics(self) -> list[str]:
        """Return names of all registered topics."""
        return self._registry.list_topics()
