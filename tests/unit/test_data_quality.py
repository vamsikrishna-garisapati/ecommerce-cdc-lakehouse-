"""Unit tests for DQ report semantics and critical-gate policy."""

from __future__ import annotations

from processing.quality.checks import CheckResult, QualityReport


def test_critical_failure_blocks_pass():
    report = QualityReport(
        checks=[
            CheckResult("SP-001", "null_keys", "critical", True, "ok"),
            CheckResult("SP-011", "scd2", "critical", False, "overlap"),
            CheckResult("W-1", "adjusted", "warning", False, "ts adjusted"),
        ]
    )
    assert report.passed is False
    assert len(report.critical_failures) == 1
    assert report.critical_failures[0].check_id == "SP-011"
    payload = report.to_dict()
    assert payload["passed"] is False
    assert payload["critical_failure_count"] == 1


def test_warnings_do_not_block():
    report = QualityReport(
        checks=[
            CheckResult("SP-001", "null_keys", "critical", True, "ok"),
            CheckResult("W-1", "scd2_ts", "warning", False, "adjusted"),
        ]
    )
    assert report.passed is True
    assert report.critical_failures == []


def test_empty_suite_passes():
    assert QualityReport().passed is True
