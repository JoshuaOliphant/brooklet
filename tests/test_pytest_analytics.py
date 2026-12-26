# ABOUTME: Unit tests for pytest analytics parsing and aggregation
# ABOUTME: Tests Layer 1 (pure functions), Layer 2 (consumer integration), and Layer 3 (rendering)

import subprocess
import sys
from pathlib import Path

import pytest

import brooklet as bl
from brooklet.contrib.pytest_analytics import (
    aggregate_run,
    is_test_result,
    parse_test_event,
    render_cumulative,
    render_run_block,
    scan_runs,
)
from tests.pytest_fixtures import (
    ALL_PASS_EVENTS,
    COLLECTION_EVENTS,
    EMPTY_RUN_EVENTS,
    FIXTURE_ERROR_EVENTS,
    MIXED_OUTCOME_EVENTS,
    MULTI_RUN_EVENTS,
    SINGLE_RUN_EVENTS,
    SUBTEST_EVENTS,
    write_run_file,
)

pytest_plugins = ["pytester"]

CI_HEALTH_CHECK = Path(__file__).parent.parent / "examples" / "ci_health_check.py"


class TestParseTestEvent:
    def test_parse_test_report(self):
        event = {
            "$report_type": "TestReport",
            "nodeid": "tests/test_math.py::test_add",
            "outcome": "passed",
            "when": "call",
            "duration": 0.0032,
        }
        result = parse_test_event(event)
        assert result is not None
        assert result["report_type"] == "TestReport"
        assert result["nodeid"] == "tests/test_math.py::test_add"
        assert result["outcome"] == "passed"
        assert result["when"] == "call"
        assert result["duration"] == 0.0032

    def test_parse_session_start(self):
        event = {"$report_type": "SessionStart", "exitstatus": None}
        result = parse_test_event(event)
        assert result is not None
        assert result["report_type"] == "SessionStart"

    def test_parse_session_finish(self):
        event = {"$report_type": "SessionFinish", "exitstatus": 0}
        result = parse_test_event(event)
        assert result is not None
        assert result["report_type"] == "SessionFinish"

    def test_returns_none_for_unrecognized_type(self):
        event = {"$report_type": "UnknownThing", "data": "whatever"}
        result = parse_test_event(event)
        assert result is None

    def test_returns_none_for_missing_report_type(self):
        event = {"nodeid": "foo", "outcome": "passed"}
        result = parse_test_event(event)
        assert result is None

    def test_missing_fields_default_to_none(self):
        event = {"$report_type": "TestReport"}
        result = parse_test_event(event)
        assert result is not None
        assert result["nodeid"] is None
        assert result["outcome"] is None
        assert result["when"] is None
        assert result["duration"] == 0.0
        assert result["longrepr"] is None

    def test_null_duration_coerced_to_zero(self):
        event = {"$report_type": "TestReport", "nodeid": "t", "duration": None, "when": "call"}
        result = parse_test_event(event)
        assert result["duration"] == 0.0

    def test_string_duration_coerced_to_zero(self):
        event = {"$report_type": "TestReport", "nodeid": "t", "duration": "bad", "when": "call"}
        result = parse_test_event(event)
        assert result["duration"] == 0.0

    def test_parse_failed_test_with_longrepr(self):
        event = {
            "$report_type": "TestReport",
            "nodeid": "tests/test_math.py::test_divide",
            "outcome": "failed",
            "when": "call",
            "duration": 0.002,
            "longrepr": "ZeroDivisionError: division by zero",
        }
        result = parse_test_event(event)
        assert result["longrepr"] == "ZeroDivisionError: division by zero"

    @pytest.mark.parametrize(
        ("longrepr", "text"),
        [
            (
                {"reprcrash": {"path": "t.py", "lineno": 3, "message": "assert 1 == 2"}},
                "assert 1 == 2",
            ),
            ({"reprcrash": None}, ""),
            (["t.py", 3, "Skipped: not ready"], "Skipped: not ready"),
        ],
    )
    def test_structured_longrepr_becomes_text(self, longrepr, text):
        result = parse_test_event({"$report_type": "TestReport", "longrepr": longrepr})
        assert result["longrepr"] == text


class TestIsTestResult:
    def test_test_report_call_is_true(self):
        parsed = {"report_type": "TestReport", "when": "call"}
        assert is_test_result(parsed) is True

    def test_test_report_setup_is_false(self):
        parsed = {"report_type": "TestReport", "when": "setup"}
        assert is_test_result(parsed) is False

    def test_test_report_teardown_is_false(self):
        parsed = {"report_type": "TestReport", "when": "teardown"}
        assert is_test_result(parsed) is False

    def test_session_start_is_false(self):
        parsed = {"report_type": "SessionStart", "when": None}
        assert is_test_result(parsed) is False

    def test_collect_report_is_false(self):
        parsed = {"report_type": "CollectReport", "when": None}
        assert is_test_result(parsed) is False


class TestAggregateRun:
    def test_single_run_counts(self):
        stats = aggregate_run("test-run", SINGLE_RUN_EVENTS)
        assert stats.total == 5
        assert stats.passed == 3
        assert stats.failed == 1
        assert stats.skipped == 1
        assert stats.errored == 0

    def test_single_run_duration(self):
        stats = aggregate_run("test-run", SINGLE_RUN_EVENTS)
        # Sum of call-phase durations: 0.0032 + 0.0150 + 0.0510 + 0.0024 + 0.0001
        assert abs(stats.duration_s - 0.0717) < 0.0001

    def test_single_run_slowest(self):
        stats = aggregate_run("test-run", SINGLE_RUN_EVENTS)
        assert len(stats.slowest) == 5
        assert stats.slowest[0]["nodeid"] == "tests/test_math.py::test_multiply"
        assert stats.slowest[0]["duration"] == 0.0510

    def test_single_run_failures(self):
        stats = aggregate_run("test-run", SINGLE_RUN_EVENTS)
        assert len(stats.failures) == 1
        assert stats.failures[0]["nodeid"] == "tests/test_math.py::test_divide"
        assert "ZeroDivisionError" in stats.failures[0]["longrepr"]

    def test_all_pass_run(self):
        stats = aggregate_run("clean", ALL_PASS_EVENTS)
        assert stats.total == 3
        assert stats.passed == 3
        assert stats.failed == 0
        assert stats.failures == []

    def test_empty_run(self):
        stats = aggregate_run("empty", EMPTY_RUN_EVENTS)
        assert stats.total == 0
        assert stats.passed == 0
        assert stats.duration_s == 0.0
        assert stats.slowest == []
        assert stats.failures == []

    def test_run_id_is_set(self):
        stats = aggregate_run("my-run-id", SINGLE_RUN_EVENTS)
        assert stats.run_id == "my-run-id"


class TestRunStatsToDict:
    def test_to_dict_roundtrip(self):
        stats = aggregate_run("test-run", SINGLE_RUN_EVENTS)
        d = stats.to_dict()
        assert d["run_id"] == "test-run"
        assert d["total"] == 5
        assert d["passed"] == 3
        assert d["failed"] == 1
        assert d["skipped"] == 1
        assert isinstance(d["slowest"], list)
        assert isinstance(d["failures"], list)


class TestScanRunsSingleFile:
    def test_single_file_yields_one_run(self, tmp_path):
        reports_dir = tmp_path / "reports"
        reports_dir.mkdir()
        write_run_file(reports_dir, "results", SINGLE_RUN_EVENTS)

        runs = list(scan_runs(str(reports_dir / "results.jsonl"), mode="single-file"))
        assert len(runs) == 1
        assert runs[0].run_id == "results"
        assert runs[0].total == 5
        assert runs[0].passed == 3

    def test_single_file_run_id_from_filename(self, tmp_path):
        reports_dir = tmp_path / "reports"
        reports_dir.mkdir()
        write_run_file(reports_dir, "my-test-run", ALL_PASS_EVENTS)

        runs = list(scan_runs(str(reports_dir / "my-test-run.jsonl"), mode="single-file"))
        assert runs[0].run_id == "my-test-run"


class TestScanRunsGlob:
    def test_glob_yields_one_run_per_file(self, tmp_path):
        reports_dir = tmp_path / "reports"
        reports_dir.mkdir()
        for name, events in MULTI_RUN_EVENTS.items():
            write_run_file(reports_dir, name, events)

        runs = list(scan_runs(str(reports_dir / "run-*.jsonl"), mode="glob"))
        assert len(runs) == 3

    def test_glob_runs_in_lexicographic_order(self, tmp_path):
        reports_dir = tmp_path / "reports"
        reports_dir.mkdir()
        for name, events in MULTI_RUN_EVENTS.items():
            write_run_file(reports_dir, name, events)

        runs = list(scan_runs(str(reports_dir / "run-*.jsonl"), mode="glob"))
        assert [r.run_id for r in runs] == ["run-001", "run-002", "run-003"]

    def test_glob_run_stats_are_independent(self, tmp_path):
        reports_dir = tmp_path / "reports"
        reports_dir.mkdir()
        for name, events in MULTI_RUN_EVENTS.items():
            write_run_file(reports_dir, name, events)

        runs = list(scan_runs(str(reports_dir / "run-*.jsonl"), mode="glob"))
        # run-001: 1 pass, 1 fail
        assert runs[0].passed == 1
        assert runs[0].failed == 1
        # run-002: 2 pass
        assert runs[1].passed == 2
        assert runs[1].failed == 0
        # run-003: 2 pass, 1 skip
        assert runs[2].passed == 2
        assert runs[2].skipped == 1


class TestRenderRunBlock:
    def test_render_includes_run_id(self):
        stats = aggregate_run("test-run", SINGLE_RUN_EVENTS)
        output = render_run_block(stats)
        assert "test-run" in output

    def test_render_includes_counts(self):
        stats = aggregate_run("test-run", SINGLE_RUN_EVENTS)
        output = render_run_block(stats)
        assert "5 tests" in output
        assert "3 passed" in output
        assert "1 failed" in output
        assert "1 skipped" in output

    def test_render_includes_failures(self):
        stats = aggregate_run("test-run", SINGLE_RUN_EVENTS)
        output = render_run_block(stats)
        assert "test_divide" in output
        assert "ZeroDivisionError: division by zero" in output

    def test_render_includes_expected_failure_counts(self):
        stats = aggregate_run("mixed", MIXED_OUTCOME_EVENTS)
        assert "1 xfailed, 1 xpassed" in render_run_block(stats)
        assert "2 xfailed, 2 xpassed" in render_cumulative([stats, stats])

    def test_render_all_pass_no_failures_section(self):
        stats = aggregate_run("clean", ALL_PASS_EVENTS)
        output = render_run_block(stats)
        assert "3 passed" in output
        assert "FAIL" not in output


class TestIntegration:
    """Integration tests — full register → consume → produce roundtrip."""

    def test_register_consume_has_envelope_fields(self, tmp_path):
        """AC-1 integration: registered file yields events with _ts, _seq."""
        reports_dir = tmp_path / "reports"
        reports_dir.mkdir()
        write_run_file(reports_dir, "integration", SINGLE_RUN_EVENTS)

        stream = bl.open(str(reports_dir))
        stream.register("pytest/int", str(reports_dir / "integration.jsonl"), "single-file")
        events = list(stream.consume("pytest/int", group="int-test"))

        assert len(events) > 0
        for event in events:
            assert "_ts" in event
            assert "_seq" in event

    def test_produce_summary_to_derived_topic(self, tmp_path):
        """AC-6 integration: produce stats to a derived topic, then consume them."""
        reports_dir = tmp_path / "reports"
        reports_dir.mkdir()
        write_run_file(reports_dir, "prod-test", SINGLE_RUN_EVENTS)

        stream = bl.open(str(reports_dir))
        runs = list(scan_runs(str(reports_dir / "prod-test.jsonl"), mode="single-file"))
        assert len(runs) == 1

        # Produce summary to derived topic
        stream.produce("pytest/summaries", runs[0].to_dict(), source="pytest-analytics")

        # Consume the derived topic
        summaries = list(stream.consume("pytest/summaries", group="verify"))
        assert len(summaries) == 1
        assert summaries[0]["total"] == 5
        assert summaries[0]["passed"] == 3


class TestAggregateRunOutcomes:
    """Outcomes that pytest reports outside a plain call-phase pass or fail."""

    def test_fixture_error_counted_as_errored(self):
        stats = aggregate_run("fixture-error", FIXTURE_ERROR_EVENTS)
        assert stats.total == 1
        assert stats.errored == 1
        assert stats.passed == 0
        assert stats.failures == [
            {
                "nodeid": "test_db.py::test_setup_error",
                "longrepr": "RuntimeError: database unavailable",
            }
        ]

    def test_mixed_outcomes(self):
        stats = aggregate_run("mixed", MIXED_OUTCOME_EVENTS)
        assert stats.passed == 1
        assert stats.failed == 1
        assert stats.skipped == 2
        assert stats.errored == 1
        assert stats.xfailed == 1
        assert stats.xpassed == 1
        assert stats.failures == [
            {
                "nodeid": "test_mix.py::test_teardown_error",
                "longrepr": "RuntimeError: cleanup failed",
            },
            {"nodeid": "test_mix.py::test_xpass_strict", "longrepr": "[XPASS(strict)] "},
        ]

    def test_passed_test_with_teardown_error_is_one_test(self):
        stats = aggregate_run("mixed", MIXED_OUTCOME_EVENTS)
        assert stats.total == 6

    def test_collection_error_and_module_skip(self):
        stats = aggregate_run("collection", COLLECTION_EVENTS)
        assert stats.total == 2
        assert stats.errored == 1
        assert stats.skipped == 1
        assert stats.failures[0]["nodeid"] == "test_broken.py"
        assert "No module named 'nope'" in stats.failures[0]["longrepr"]

    def test_failed_subtest_counted_once_through_its_test(self):
        stats = aggregate_run("subtests", SUBTEST_EVENTS)
        assert stats.total == 1
        assert stats.failed == 1
        assert stats.failures == [
            {"nodeid": "test_sub.py::test_sub", "longrepr": "contains 1 failed subtest"}
        ]

    def test_counts_match_pytest_summary_line(self, pytester):
        pytester.makepyfile(
            test_outcomes="""
            import pytest

            @pytest.fixture
            def broken_setup():
                raise RuntimeError("database unavailable")

            @pytest.fixture
            def broken_teardown():
                yield
                raise RuntimeError("cleanup failed")

            def test_pass():
                pass

            def test_fail():
                assert 1 + 1 == 3

            def test_setup_error(broken_setup):
                pass

            def test_teardown_error(broken_teardown):
                pass

            def test_fail_and_teardown_error(broken_teardown):
                assert False

            @pytest.mark.skip(reason="not ready")
            def test_skip_mark():
                pass

            def test_skip_in_body():
                pytest.skip("no network")

            @pytest.mark.xfail
            def test_xfail():
                assert False

            @pytest.mark.xfail
            def test_xfail_in_setup(broken_setup):
                pass

            @pytest.mark.xfail
            def test_xpass():
                pass
            """,
            test_broken="import nope_missing",
        )
        result = pytester.runpytest_subprocess(
            "--report-log=report.jsonl", "--continue-on-collection-errors"
        )

        [stats] = scan_runs(str(pytester.path / "report.jsonl"))

        assert result.parseoutcomes() == {
            "passed": stats.passed,
            "failed": stats.failed,
            "skipped": stats.skipped,
            "errors": stats.errored,
            "xfailed": stats.xfailed,
            "xpassed": stats.xpassed,
        }
        assert stats.total == 11


class TestCiHealthCheckExample:
    def test_fixture_error_fails_the_gate(self, tmp_path):
        from typer.testing import CliRunner

        from brooklet.cli.app import app

        report = write_run_file(tmp_path, "report", FIXTURE_ERROR_EVENTS)
        scan = CliRunner().invoke(
            app, ["pytest", "scan", str(report), "--output", "pytest/summaries"]
        )
        assert scan.exit_code == 0

        gate = subprocess.run(
            [sys.executable, str(CI_HEALTH_CHECK), str(tmp_path)], capture_output=True, text=True
        )

        assert gate.returncode == 1
        assert gate.stderr == ""
        assert "test_db.py::test_setup_error: RuntimeError: database unavailable" in gate.stdout


class TestRenderCumulative:
    """Test render_cumulative — aggregate totals across runs."""

    def test_empty_runs(self):
        output = render_cumulative([])
        assert output == "No runs processed."

    def test_multi_run_totals(self):
        stats1 = aggregate_run("run-1", SINGLE_RUN_EVENTS)
        stats2 = aggregate_run("run-2", ALL_PASS_EVENTS)
        output = render_cumulative([stats1, stats2])
        assert "2 runs totals" in output
        assert "8 tests" in output
        assert "6 passed" in output


class TestScanRunsValidation:
    """Test scan_runs input validation."""

    def test_invalid_mode_raises_value_error(self, tmp_path):
        reports_dir = tmp_path / "reports"
        reports_dir.mkdir()
        write_run_file(reports_dir, "test", SINGLE_RUN_EVENTS)

        with pytest.raises(ValueError, match="mode must be one of"):
            list(scan_runs(str(reports_dir / "test.jsonl"), mode="multi-file"))

    def test_missing_file_raises_file_not_found(self, tmp_path):
        with pytest.raises(FileNotFoundError, match="Report log not found"):
            list(scan_runs(str(tmp_path / "nonexistent.jsonl"), mode="single-file"))


class TestMainCLI:
    """Test pytest Typer CLI commands via the brooklet CLI app."""

    def test_single_file_prints_output(self, tmp_path):
        from typer.testing import CliRunner

        from brooklet.cli.app import app

        runner = CliRunner()
        reports_dir = tmp_path / "reports"
        reports_dir.mkdir()
        write_run_file(reports_dir, "cli-test", SINGLE_RUN_EVENTS)

        result = runner.invoke(app, ["pytest", "scan", str(reports_dir / "cli-test.jsonl")])
        assert result.exit_code == 0
        assert "cli-test" in result.output
        assert "5 tests" in result.output
        assert "1 runs totals" in result.output

    def test_glob_mode_prints_multiple_runs(self, tmp_path):
        from typer.testing import CliRunner

        from brooklet.cli.app import app

        runner = CliRunner()
        reports_dir = tmp_path / "reports"
        reports_dir.mkdir()
        for name, events in MULTI_RUN_EVENTS.items():
            write_run_file(reports_dir, name, events)

        result = runner.invoke(app, ["pytest", "scan", str(reports_dir / "run-*.jsonl"), "--glob"])
        assert result.exit_code == 0
        assert "run-001" in result.output
        assert "run-002" in result.output
        assert "run-003" in result.output
        assert "3 runs totals" in result.output

    def test_output_flag_produces_to_topic(self, tmp_path):
        from typer.testing import CliRunner

        from brooklet.cli.app import app

        runner = CliRunner()
        reports_dir = tmp_path / "reports"
        reports_dir.mkdir()
        write_run_file(reports_dir, "output-test", SINGLE_RUN_EVENTS)

        result = runner.invoke(
            app,
            [
                "pytest",
                "scan",
                str(reports_dir / "output-test.jsonl"),
                "--output",
                "pytest/summaries",
            ],
        )
        assert result.exit_code == 0

        # Verify events were produced
        stream = bl.open(str(reports_dir))
        summaries = list(stream.consume("pytest/summaries", group="verify"))
        assert len(summaries) == 1
        assert summaries[0]["total"] == 5

    def test_missing_file_exits_with_error(self, tmp_path):
        from typer.testing import CliRunner

        from brooklet.cli.app import app

        runner = CliRunner()
        result = runner.invoke(app, ["pytest", "scan", str(tmp_path / "nope.jsonl")])
        assert result.exit_code == 1


# ---------------------------------------------------------------------------
# Coverage gaps: helpers, follow mode, formatting, plugin error paths
# ---------------------------------------------------------------------------


class TestPytestAnalyticsGaps:
    def test_topic_for_path_uses_short_hash(self, tmp_path):
        """_topic_for_path returns 'pytest/<8-char-hash>'."""
        from brooklet.contrib.pytest_analytics import _topic_for_path

        report = tmp_path / "report.jsonl"
        report.write_text("")
        topic = _topic_for_path(str(report))
        assert topic.startswith("pytest/")
        assert len(topic.split("/")[1]) == 8

    def test_parse_file_events_skips_blank_lines(self, tmp_path):
        """Blank lines in a JSONL report are silently skipped."""
        from brooklet.contrib.pytest_analytics import _parse_file_events

        report = tmp_path / "report.jsonl"
        report.write_text(
            '\n\n{"$report_type": "TestReport", "nodeid": "x", "outcome": "passed",'
            ' "when": "call", "duration": 0.001}\n\n'
        )
        events = _parse_file_events(str(report))
        assert len(events) == 1

    def test_parse_file_events_warns_on_malformed_lines(self, tmp_path, capsys):
        """Malformed JSON lines are skipped and a warning is printed."""
        from brooklet.contrib.pytest_analytics import _parse_file_events

        report = tmp_path / "report.jsonl"
        report.write_text(
            "NOT-JSON\n[1, 2]\n"
            '{"$report_type": "TestReport", "nodeid": "x", "outcome": "passed",'
            ' "when": "call", "duration": 0.001}\n'
        )
        events = _parse_file_events(str(report))
        assert len(events) == 1
        captured = capsys.readouterr()
        assert "lines failed JSON parsing" in captured.err

    def test_format_duration_branches(self):
        """_format_duration covers ms, seconds, and minutes branches."""
        from brooklet.contrib.pytest_analytics import _format_duration

        assert "ms" in _format_duration(0.5)
        assert _format_duration(1.5).endswith("s")
        assert _format_duration(120.0).endswith("m")

    def test_scan_runs_follow_yields_running_aggregates(self, tmp_path):
        """Follow mode opens a brooklet consumer and yields aggregates per event."""
        report = tmp_path / "report.jsonl"
        report.write_text(
            '{"$report_type": "TestReport", "nodeid": "x", "outcome": "passed",'
            ' "when": "call", "duration": 0.001}\n'
        )

        gen = scan_runs(path=str(report), mode="single-file", follow=True)
        # Pull one aggregate from the generator (the existing event)
        first = next(gen)
        gen.close()
        assert first.run_id == "report"
        assert first.total == 1

    def test_scan_runs_glob_follow_keeps_runs_separate(self, tmp_path):
        """Each file is its own run while following, as it is in batch mode."""
        write_run_file(tmp_path, "run-a", ALL_PASS_EVENTS)
        write_run_file(tmp_path, "run-b", ALL_PASS_EVENTS)
        expected = {s.run_id: s.total for s in scan_runs(str(tmp_path / "*.jsonl"), mode="glob")}

        gen = scan_runs(str(tmp_path / "*.jsonl"), mode="glob", follow=True)
        latest = {}
        for _ in range(2 * len(ALL_PASS_EVENTS)):
            stats = next(gen)
            latest[stats.run_id] = stats.total
        gen.close()

        assert latest == expected

    def test_scan_runs_invalid_mode_raises(self, tmp_path):
        from brooklet.contrib.pytest_analytics import scan_runs as _scan

        with pytest.raises(ValueError, match="mode must be one of"):
            list(_scan(path=str(tmp_path / "x"), mode="other"))

    def test_scan_runs_missing_single_file_raises(self, tmp_path):
        from brooklet.contrib.pytest_analytics import scan_runs as _scan

        with pytest.raises(FileNotFoundError, match="Report log not found"):
            list(_scan(path=str(tmp_path / "missing.jsonl"), mode="single-file"))

    def test_plugin_warns_on_produce_error(self, tmp_path, monkeypatch):
        """If stream.produce raises, the plugin prints a warning and continues."""
        from typer.testing import CliRunner

        from brooklet.cli.app import app

        report = tmp_path / "report.jsonl"
        write_run_file(tmp_path, "report", ALL_PASS_EVENTS)

        def boom_produce(self, topic, event, **kwargs):
            raise OSError("simulated produce failure")

        monkeypatch.setattr("brooklet.core.stream.Stream.produce", boom_produce)
        runner = CliRunner()
        result = runner.invoke(
            app,
            [
                "pytest",
                "scan",
                str(report),
                "--output",
                "stats",
                "--stream-dir",
                str(tmp_path / "stream"),
            ],
        )
        assert result.exit_code == 0
        assert "failed to produce" in result.output

    def test_plugin_handles_keyboard_interrupt_gracefully(self, tmp_path, monkeypatch):
        """KeyboardInterrupt mid-scan still emits cumulative totals if any runs collected."""
        from typer.testing import CliRunner

        from brooklet.cli.app import app
        from brooklet.contrib import pytest_analytics as pa
        from brooklet.contrib.pytest_analytics import RunStats

        write_run_file(tmp_path, "report", ALL_PASS_EVENTS)

        def yield_then_interrupt(*args, **kwargs):
            yield RunStats(run_id="r1", total=3, passed=3)
            raise KeyboardInterrupt

        monkeypatch.setattr(pa, "scan_runs", yield_then_interrupt)

        runner = CliRunner()
        result = runner.invoke(
            app,
            ["pytest", "scan", str(tmp_path / "report.jsonl")],
        )
        assert result.exit_code == 0
        assert "1 runs totals" in result.output

    def test_plugin_handles_broken_pipe(self, tmp_path, monkeypatch):
        """BrokenPipeError during scan is swallowed silently (e.g. piped to head)."""
        from typer.testing import CliRunner

        from brooklet.cli.app import app
        from brooklet.contrib import pytest_analytics as pa

        write_run_file(tmp_path, "report", ALL_PASS_EVENTS)

        def boom_scan(*args, **kwargs):
            raise BrokenPipeError
            yield  # pragma: no cover

        monkeypatch.setattr(pa, "scan_runs", boom_scan)
        runner = CliRunner()
        result = runner.invoke(app, ["pytest", "scan", str(tmp_path / "report.jsonl")])
        assert result.exit_code == 0

    def test_plugin_handles_value_error(self, tmp_path, monkeypatch):
        """ValueError during scan exits non-zero with an error message."""
        from typer.testing import CliRunner

        from brooklet.cli.app import app
        from brooklet.contrib import pytest_analytics as pa

        write_run_file(tmp_path, "report", ALL_PASS_EVENTS)

        def boom_scan(*args, **kwargs):
            raise ValueError("simulated value error")
            yield  # pragma: no cover

        monkeypatch.setattr(pa, "scan_runs", boom_scan)
        runner = CliRunner()
        result = runner.invoke(app, ["pytest", "scan", str(tmp_path / "report.jsonl")])
        assert result.exit_code == 1
        assert "simulated value error" in result.output

    def test_plugin_missing_file_exits_one(self, tmp_path):
        """Single-file mode with non-existent path exits 1."""
        from typer.testing import CliRunner

        from brooklet.cli.app import app

        runner = CliRunner()
        result = runner.invoke(app, ["pytest", "scan", str(tmp_path / "ghost.jsonl")])
        assert result.exit_code == 1
        assert "File not found" in result.output
