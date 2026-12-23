# ABOUTME: Tests for the segment-file naming convention module
# ABOUTME: Verifies filename formatting, number parsing, listing, and glob pattern building

from pathlib import Path

from brooklet.storage import segments


class TestFilename:
    def test_zero_pads_to_four_digits(self):
        assert segments.filename(1) == "data-0001.jsonl"
        assert segments.filename(42) == "data-0042.jsonl"

    def test_does_not_truncate_large_numbers(self):
        assert segments.filename(12345) == "data-12345.jsonl"


class TestParseNumber:
    def test_parses_segment_number(self):
        assert segments.parse_number("/some/path/data-0003.jsonl") == 3

    def test_parses_bare_filename(self):
        assert segments.parse_number("data-0007.jsonl") == 7

    def test_returns_none_for_non_segment(self):
        assert segments.parse_number("data.jsonl") is None
        assert segments.parse_number("/path/other.jsonl") is None

    def test_roundtrips_with_filename(self):
        assert segments.parse_number(segments.filename(99)) == 99


class TestListSegments:
    def test_orders_by_segment_number(self, tmp_path):
        for number in (10000, 9999, 2):
            (tmp_path / segments.filename(number)).touch()
        assert [p.name for p in segments.list_segments(tmp_path)] == [
            "data-0002.jsonl",
            "data-9999.jsonl",
            "data-10000.jsonl",
        ]

    def test_ignores_files_without_a_segment_number(self, tmp_path):
        for name in ("data-0001.jsonl", "data-abc.jsonl", "data.jsonl"):
            (tmp_path / name).touch()
        assert segments.list_segments(tmp_path) == [tmp_path / "data-0001.jsonl"]


class TestGlobPattern:
    def test_builds_pattern_under_topic_dir(self):
        assert segments.glob_pattern(Path("/streams/events")) == "/streams/events/data-*.jsonl"
