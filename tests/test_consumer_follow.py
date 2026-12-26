# ABOUTME: Tests for consumer follow mode — tailing JSONL files for new events
# ABOUTME: Covers catch-up, append detection, offset persistence, and glob+follow

import contextlib
import json
import logging
import threading
import time

import pytest

from brooklet.core.consumer import Consumer


class TestConsumerFollow:
    def test_follow_catches_up_then_tails(self, sample_jsonl, offsets_dir):
        """Reads existing events first before tailing for new ones."""
        events_seen = []

        def consume_in_thread():
            consumer = Consumer(
                path=str(sample_jsonl),
                mode="single-file",
                group="test",
                topic="follow",
                offsets_dir=offsets_dir,
                follow=True,
            )
            for event in consumer:
                events_seen.append(event)
                if len(events_seen) >= 4:
                    consumer.close()
                    break

        thread = threading.Thread(target=consume_in_thread)
        thread.start()

        # Give consumer time to read existing 3 events and start tailing
        time.sleep(0.5)

        # Append a new event
        with open(sample_jsonl, "a") as f:
            f.write(json.dumps({"type": "new", "message": "appended"}) + "\n")

        thread.join(timeout=5)
        assert not thread.is_alive(), "Consumer thread didn't finish"

        assert len(events_seen) == 4
        assert events_seen[0]["type"] == "start"
        assert events_seen[3]["type"] == "new"

    def test_follow_detects_appended_lines(self, empty_jsonl, offsets_dir):
        """New lines written after consumer starts are yielded."""
        events_seen = []

        def consume_in_thread():
            consumer = Consumer(
                path=str(empty_jsonl),
                mode="single-file",
                group="test",
                topic="follow-append",
                offsets_dir=offsets_dir,
                follow=True,
            )
            for event in consumer:
                events_seen.append(event)
                if len(events_seen) >= 2:
                    consumer.close()
                    break

        thread = threading.Thread(target=consume_in_thread)
        thread.start()

        # Wait for consumer to start tailing
        time.sleep(0.5)

        # Append events
        with open(empty_jsonl, "a") as f:
            f.write(json.dumps({"type": "first"}) + "\n")
            f.flush()
            time.sleep(0.3)
            f.write(json.dumps({"type": "second"}) + "\n")
            f.flush()

        thread.join(timeout=5)
        assert not thread.is_alive(), "Consumer thread didn't finish"

        assert len(events_seen) == 2
        assert events_seen[0]["type"] == "first"
        assert events_seen[1]["type"] == "second"

    def test_follow_saves_offset_on_close(self, sample_jsonl, offsets_dir):
        """Offset is persisted when follow consumer is closed."""
        from brooklet.storage.offsets import load

        events_seen = []

        def consume_in_thread():
            consumer = Consumer(
                path=str(sample_jsonl),
                mode="single-file",
                group="test",
                topic="follow-close",
                offsets_dir=offsets_dir,
                follow=True,
            )
            for event in consumer:
                events_seen.append(event)
                if len(events_seen) >= 3:
                    consumer.close()
                    break

        thread = threading.Thread(target=consume_in_thread)
        thread.start()
        thread.join(timeout=5)

        offset = load(offsets_dir, group="test", topic="follow-close")
        assert offset > 0

    def test_glob_follow_catches_up_then_tails(self, tmp_path, offsets_dir):
        """Glob+follow reads existing files then tails for appends."""
        d = tmp_path / "sessions"
        d.mkdir()
        (d / "a.jsonl").write_text(json.dumps({"type": "a1"}) + "\n")
        (d / "b.jsonl").write_text(json.dumps({"type": "b1"}) + "\n")

        events_seen = []

        def consume_in_thread():
            consumer = Consumer(
                path=str(d / "*.jsonl"),
                mode="glob",
                group="test",
                topic="glob-follow",
                offsets_dir=offsets_dir,
                follow=True,
            )
            for event in consumer:
                events_seen.append(event)
                if len(events_seen) >= 3:
                    consumer.close()
                    break

        thread = threading.Thread(target=consume_in_thread)
        thread.start()
        time.sleep(1.0)

        # Append to existing file
        with open(d / "b.jsonl", "a") as f:
            f.write(json.dumps({"type": "b2"}) + "\n")
            f.flush()

        thread.join(timeout=5)
        assert not thread.is_alive(), "Consumer thread didn't finish"

        assert len(events_seen) == 3
        types = [e["type"] for e in events_seen]
        assert types[:2] == ["a1", "b1"]
        assert "b2" in types

    def test_glob_follow_detects_new_files(self, tmp_path, offsets_dir):
        """Glob+follow detects new files created in the directory."""
        d = tmp_path / "sessions"
        d.mkdir()
        (d / "a.jsonl").write_text(json.dumps({"type": "a1"}) + "\n")

        events_seen = []

        def consume_in_thread():
            consumer = Consumer(
                path=str(d / "*.jsonl"),
                mode="glob",
                group="test",
                topic="glob-follow-new",
                offsets_dir=offsets_dir,
                follow=True,
            )
            for event in consumer:
                events_seen.append(event)
                if len(events_seen) >= 2:
                    consumer.close()
                    break

        thread = threading.Thread(target=consume_in_thread)
        thread.start()
        time.sleep(1.0)

        # Create a new file
        (d / "c.jsonl").write_text(json.dumps({"type": "c1"}) + "\n")

        thread.join(timeout=5)
        assert not thread.is_alive(), "Consumer thread didn't finish"

        assert len(events_seen) == 2
        types = [e["type"] for e in events_seen]
        assert "a1" in types
        assert "c1" in types

    def test_glob_follow_offset_persistence(self, tmp_path, offsets_dir):
        """Glob+follow resumes from saved offset after restart."""
        from brooklet.storage.offsets import load

        d = tmp_path / "sessions"
        d.mkdir()
        (d / "a.jsonl").write_text(json.dumps({"type": "a1"}) + "\n")
        (d / "b.jsonl").write_text(json.dumps({"type": "b1"}) + "\n")

        # First pass: batch read to set the offset
        c1 = Consumer(
            path=str(d / "*.jsonl"),
            mode="glob",
            group="test",
            topic="glob-follow-persist",
            offsets_dir=offsets_dir,
        )
        list(c1)
        c1.close()

        offset_after_batch = load(offsets_dir, "test", "glob-follow-persist")
        assert offset_after_batch == {str(p): p.stat().st_size for p in d.iterdir()}

        # Second pass: follow mode, should only get new events
        events_seen = []

        def consume_in_thread():
            consumer = Consumer(
                path=str(d / "*.jsonl"),
                mode="glob",
                group="test",
                topic="glob-follow-persist",
                offsets_dir=offsets_dir,
                follow=True,
            )
            for event in consumer:
                events_seen.append(event)
                if len(events_seen) >= 1:
                    consumer.close()
                    break

        thread = threading.Thread(target=consume_in_thread)
        thread.start()
        time.sleep(1.0)

        # Append new data
        with open(d / "b.jsonl", "a") as f:
            f.write(json.dumps({"type": "new_after_restart"}) + "\n")
            f.flush()

        thread.join(timeout=5)
        assert not thread.is_alive(), "Consumer thread didn't finish"

        assert len(events_seen) == 1
        assert events_seen[0]["type"] == "new_after_restart"

    def test_glob_catch_up_survives_missing_file(self, tmp_path, offsets_dir):
        """Catch-up skips files that vanish between glob and open."""
        d = tmp_path / "sessions"
        d.mkdir()
        (d / "a.jsonl").write_text(json.dumps({"type": "a1"}) + "\n")
        (d / "b.jsonl").write_text(json.dumps({"type": "b1"}) + "\n")
        (d / "c.jsonl").write_text(json.dumps({"type": "c1"}) + "\n")

        # Simulate a file list that includes a file that will be deleted
        import glob as glob_module
        from unittest.mock import patch

        real_files = sorted(glob_module.glob(str(d / "*.jsonl")))
        assert len(real_files) == 3

        # Delete b.jsonl after glob but before open
        (d / "b.jsonl").unlink()

        consumer = Consumer(
            path=str(d / "*.jsonl"),
            mode="glob",
            group="test",
            topic="glob-missing",
            offsets_dir=offsets_dir,
        )
        # Patch glob to return the original list (including deleted file)
        with patch.object(glob_module, "glob", return_value=real_files):
            events = list(consumer)
        consumer.close()

        # Should get a1 and c1, skipping the missing b.jsonl
        types = [e["type"] for e in events]
        assert "a1" in types
        assert "c1" in types
        assert "b1" not in types


class TestObserverJoinTimeout:
    """Tests for observer.join() timeout to prevent hang on shutdown."""

    def test_iterate_follow_joins_with_timeout(self, sample_jsonl, offsets_dir):
        """_iterate_follow calls observer.join() with a timeout."""
        events_seen = []

        def consume_in_thread():
            consumer = Consumer(
                path=str(sample_jsonl),
                mode="single-file",
                group="test",
                topic="join-timeout",
                offsets_dir=offsets_dir,
                follow=True,
            )
            for event in consumer:
                events_seen.append(event)
                if len(events_seen) >= 3:
                    consumer.close()
                    break

        thread = threading.Thread(target=consume_in_thread)
        thread.start()
        thread.join(timeout=5)
        assert not thread.is_alive()

    def test_glob_follow_joins_with_timeout(self, tmp_path, offsets_dir):
        """_iterate_glob_follow calls observer.join() with a timeout."""
        d = tmp_path / "sessions"
        d.mkdir()
        (d / "a.jsonl").write_text(json.dumps({"type": "a1"}) + "\n")

        events_seen = []

        def consume_in_thread():
            consumer = Consumer(
                path=str(d / "*.jsonl"),
                mode="glob",
                group="test",
                topic="glob-join-timeout",
                offsets_dir=offsets_dir,
                follow=True,
            )
            for event in consumer:
                events_seen.append(event)
                if len(events_seen) >= 1:
                    consumer.close()
                    break

        thread = threading.Thread(target=consume_in_thread)
        thread.start()
        thread.join(timeout=5)
        assert not thread.is_alive()

    def test_close_completes_without_hang(self, sample_jsonl, offsets_dir):
        """close() with a real observer completes within a bounded time."""
        events_seen = []

        def consume_in_thread():
            consumer = Consumer(
                path=str(sample_jsonl),
                mode="single-file",
                group="test",
                topic="close-no-hang",
                offsets_dir=offsets_dir,
                follow=True,
            )
            for event in consumer:
                events_seen.append(event)
                if len(events_seen) >= 2:
                    consumer.close()
                    break

        thread = threading.Thread(target=consume_in_thread)
        thread.start()
        thread.join(timeout=5)
        assert not thread.is_alive(), "Consumer thread hung — close() did not complete"

    def test_stop_observer_stops_cleanly(self, tmp_path, offsets_dir, caplog):
        """_stop_observer stops a real watchdog Observer without logging errors."""
        from watchdog.observers import Observer

        consumer = Consumer(
            path=str(tmp_path / "dummy.jsonl"),
            mode="single-file",
            group="test",
            topic="stop-observer",
            offsets_dir=offsets_dir,
        )

        observer = Observer()
        observer.schedule(
            # Minimal no-op handler; we just need a running observer
            type("H", (), {"dispatch": lambda self, e: None})(),
            str(tmp_path),
            recursive=False,
        )
        observer.start()

        with caplog.at_level(logging.ERROR, logger="brooklet"):
            consumer._stop_observer(observer)

        assert not observer.is_alive()
        # A cleanly stopped observer should NOT trigger the error log.
        # NOTE: The hung-observer code path (daemon=True + logger.error) is
        # not tested here because reliably simulating a hung watchdog thread
        # without mocks is impractical. This is an accepted pragmatic gap.
        assert not any("did not stop" in r.message for r in caplog.records)


class TestGlobFollowDelivery:
    """Glob follow delivers each event once, however the change is noticed."""

    def _write(self, path, *types):
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(path, "a") as f:
            f.writelines(json.dumps({"type": t}) + "\n" for t in types)

    def _consumer(self, pattern, offsets_dir, follow=True):
        return Consumer(
            path=str(pattern),
            mode="glob",
            group="g",
            topic="t",
            offsets_dir=offsets_dir,
            follow=follow,
        )

    def _follow(self, consumer, expected, then):
        """Follow until `expected` events arrive, calling `then` after the first."""
        seen = []
        give_up = threading.Timer(3, consumer.close)
        give_up.start()
        for event in consumer:
            seen.append(event["type"])
            if len(seen) == 1:
                then()
            if len(seen) == expected:
                break
        give_up.cancel()
        consumer.close()
        return seen

    @pytest.mark.parametrize("names", [("data-0001", "data-0002"), ("a", "b")])
    def test_polled_events_are_not_redelivered(self, tmp_path, offsets_dir, monkeypatch, names):
        monkeypatch.setattr(Consumer, "_observe", lambda *_: contextlib.nullcontext())
        first, second = (tmp_path / f"{name}.jsonl" for name in names)
        self._write(first, "one")

        def later():
            self._write(second, "two")

        pattern = tmp_path / "*.jsonl"
        assert self._follow(self._consumer(pattern, offsets_dir), 2, later) == ["one", "two"]
        assert list(self._consumer(pattern, offsets_dir, follow=False)) == []

    def test_event_written_in_two_chunks_is_delivered_whole(self, tmp_path, offsets_dir):
        path = tmp_path / "a.jsonl"
        self._write(path, "one")
        head, tail = b'{"type": "caf\xc3', b'\xa9"}\n'

        with open(path, "ab") as f:
            f.write(head)
        batch = self._consumer(tmp_path / "*.jsonl", offsets_dir, follow=False)
        assert [e["type"] for e in batch] == ["one"]

        with open(path, "ab") as f:
            f.write(tail)
        batch = self._consumer(tmp_path / "*.jsonl", offsets_dir, follow=False)
        assert [e["type"] for e in batch] == ["café"]

    def test_last_line_without_a_newline_is_delivered(self, tmp_path, offsets_dir):
        (tmp_path / "a.jsonl").write_text('{"type": "one"}')

        batch = self._consumer(tmp_path / "*.jsonl", offsets_dir, follow=False)
        assert [e["type"] for e in batch] == ["one"]

    def test_new_file_below_a_wildcard_directory_is_delivered(self, tmp_path, offsets_dir):
        self._write(tmp_path / "p1" / "a.jsonl", "one")

        def later():
            self._write(tmp_path / "p2" / "b.jsonl", "two")

        consumer = self._consumer(tmp_path / "*" / "*.jsonl", offsets_dir)
        assert self._follow(consumer, 2, later) == ["one", "two"]

    def test_unnumbered_file_joining_segments_keeps_their_positions(self, tmp_path, offsets_dir):
        self._write(tmp_path / "data-0001.jsonl", "one")

        def later():
            self._write(tmp_path / "extra.jsonl", "two")

        pattern = tmp_path / "*.jsonl"
        assert self._follow(self._consumer(pattern, offsets_dir), 2, later) == ["one", "two"]
        assert list(self._consumer(pattern, offsets_dir, follow=False)) == []
