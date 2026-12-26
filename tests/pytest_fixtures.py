# ABOUTME: Hardcoded pytest-reportlog JSONL fixtures for testing
# ABOUTME: Event shapes are trimmed from logs written by pytest --report-log

import json
from pathlib import Path


def _line(obj: dict) -> str:
    return json.dumps(obj) + "\n"


def _report(nodeid: str, when: str, outcome: str = "passed", **fields) -> dict:
    """One TestReport event: a single phase of a single test."""
    return {
        "nodeid": nodeid,
        "outcome": outcome,
        "longrepr": None,
        "when": when,
        "duration": 0.0001,
        "$report_type": "TestReport",
        **fields,
    }


def _test(nodeid: str, outcome: str = "passed", **call_fields) -> list[dict]:
    """The setup, call and teardown reports of a test whose fixtures all work."""
    return [
        _report(nodeid, "setup"),
        _report(nodeid, "call", outcome, **call_fields),
        _report(nodeid, "teardown"),
    ]


def _crash(path: str, lineno: int, message: str) -> dict:
    """The longrepr of a raised exception."""
    return {
        "reprcrash": {"path": f"/repo/{path}", "lineno": lineno, "message": message},
        "reprtraceback": {"reprentries": [], "extraline": None, "style": "long"},
        "sections": [],
        "chain": [],
    }


def _skip(path: str, lineno: int, reason: str) -> list:
    """The longrepr of a skip."""
    return [f"/repo/{path}", lineno, f"Skipped: {reason}"]


SESSION_START = {"pytest_version": "9.2.0", "$report_type": "SessionStart"}


def _session_finish(exitstatus: int) -> dict:
    return {"exitstatus": exitstatus, "$report_type": "SessionFinish"}


def _collect_report(nodeid: str, outcome: str = "passed", longrepr=None) -> dict:
    return {
        "nodeid": nodeid,
        "outcome": outcome,
        "longrepr": longrepr,
        "result": None,
        "sections": [],
        "$report_type": "CollectReport",
    }


# --- Single run: 5 tests (3 pass, 1 fail, 1 skip) ---

SINGLE_RUN_EVENTS = [
    SESSION_START,
    _collect_report(""),
    *_test("tests/test_math.py::test_add", duration=0.0032),
    *_test("tests/test_math.py::test_subtract", duration=0.0150),
    *_test("tests/test_math.py::test_multiply", duration=0.0510),
    *_test(
        "tests/test_math.py::test_divide",
        "failed",
        duration=0.0024,
        longrepr=_crash("tests/test_math.py", 20, "ZeroDivisionError: division by zero"),
    ),
    *_test(
        "tests/test_math.py::test_power",
        "skipped",
        longrepr=_skip("tests/test_math.py", 24, "not supported"),
    ),
    _session_finish(1),
]

# --- All-pass run: 3 tests ---

ALL_PASS_EVENTS = [
    SESSION_START,
    *_test("tests/test_utils.py::test_strip", duration=0.001),
    *_test("tests/test_utils.py::test_join", duration=0.002),
    *_test("tests/test_utils.py::test_split", duration=0.003),
    _session_finish(0),
]

# --- Empty run: session lifecycle only ---

EMPTY_RUN_EVENTS = [SESSION_START, _session_finish(5)]

# --- Fixture error: the only test never reaches its call phase ---

FIXTURE_ERROR_EVENTS = [
    SESSION_START,
    _report(
        "test_db.py::test_setup_error",
        "setup",
        "failed",
        longrepr=_crash("test_db.py", 6, "RuntimeError: database unavailable"),
    ),
    _report("test_db.py::test_setup_error", "teardown"),
    _session_finish(1),
]

# --- Every other outcome: "1 failed, 1 passed, 2 skipped, 1 xfailed, 1 xpassed, 1 error" ---

MIXED_OUTCOME_EVENTS = [
    SESSION_START,
    _report("test_mix.py::test_teardown_error", "setup"),
    _report("test_mix.py::test_teardown_error", "call"),
    _report(
        "test_mix.py::test_teardown_error",
        "teardown",
        "failed",
        longrepr=_crash("test_mix.py", 12, "RuntimeError: cleanup failed"),
    ),
    _report(
        "test_mix.py::test_skip_mark",
        "setup",
        "skipped",
        longrepr=_skip("test_mix.py", 31, "not ready"),
    ),
    _report("test_mix.py::test_skip_mark", "teardown"),
    *_test(
        "test_mix.py::test_skip_in_body",
        "skipped",
        longrepr=_skip("test_mix.py", 37, "no network"),
    ),
    *_test(
        "test_mix.py::test_xfail",
        "skipped",
        longrepr=_crash("test_mix.py", 42, "assert False"),
        wasxfail="known bug",
    ),
    *_test("test_mix.py::test_xpass", wasxfail=""),
    *_test("test_mix.py::test_xpass_strict", "failed", longrepr="[XPASS(strict)] "),
    _session_finish(1),
]

# --- Subtests: pytest also fails the test that contains the failed subtest ---

SUBTEST_EVENTS = [
    SESSION_START,
    _report("test_sub.py::test_sub", "setup"),
    {
        **_report(
            "test_sub.py::test_sub",
            "call",
            "failed",
            longrepr=_crash("test_sub.py", 12, "assert 0"),
        ),
        "_subtest.context": {"msg": "a", "kwargs": {}},
        "$report_type": "SubTestReport",
    },
    _report("test_sub.py::test_sub", "call", "failed", longrepr="contains 1 failed subtest"),
    _report("test_sub.py::test_sub", "teardown"),
    _session_finish(1),
]

# --- Collection: one module fails to import, another skips itself ---

COLLECTION_EVENTS = [
    SESSION_START,
    _collect_report(""),
    _collect_report(
        "test_broken.py",
        "failed",
        "ImportError while importing test module '/repo/test_broken.py'.\n"
        "E   ModuleNotFoundError: No module named 'nope'",
    ),
    _collect_report(
        "test_optional.py", "skipped", _skip("test_optional.py", 2, "optional dependency")
    ),
    _session_finish(2),
]

# --- Multi-run: 3 separate runs with varying outcomes (for glob mode) ---

MULTI_RUN_EVENTS = {
    "run-001": [
        SESSION_START,
        *_test("tests/test_core.py::test_a", duration=0.010),
        *_test(
            "tests/test_core.py::test_b",
            "failed",
            duration=0.020,
            longrepr=_crash("tests/test_core.py", 8, "AssertionError: expected True"),
        ),
        _session_finish(1),
    ],
    "run-002": [
        SESSION_START,
        *_test("tests/test_core.py::test_a", duration=0.012),
        *_test("tests/test_core.py::test_b", duration=0.018),
        _session_finish(0),
    ],
    "run-003": [
        SESSION_START,
        *_test("tests/test_core.py::test_a", duration=0.011),
        *_test(
            "tests/test_core.py::test_b",
            "skipped",
            duration=0.001,
            longrepr=_skip("tests/test_core.py", 8, "flaky"),
        ),
        *_test("tests/test_core.py::test_c", duration=0.005),
        _session_finish(0),
    ],
}


def write_run_file(directory: Path, name: str, events: list[dict]) -> Path:
    """Write a list of events to a JSONL file in the given directory.

    Args:
        directory: Parent directory to write the file into.
        name: Filename without extension (e.g. "run-001").
        events: List of event dicts to serialize.

    Returns:
        Path to the written file.
    """
    path = directory / f"{name}.jsonl"
    with open(path, "w") as f:
        for event in events:
            f.write(_line(event))
    return path
