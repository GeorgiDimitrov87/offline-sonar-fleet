"""Unit tests for CI severity threshold logic.

Tests cover:
- Findings above threshold → FAIL
- All findings below threshold → PASS
- Empty findings → PASS
- Edge cases: exact threshold boundary, mixed severities, single finding

Requirements: 10.5
"""

from __future__ import annotations

import pytest

from src.ci.threshold import (
    BuildDecision,
    Finding,
    Severity,
    evaluate_findings,
    findings_above_threshold,
)


class TestEvaluateFindingsAboveThreshold:
    """Test cases where findings at or above threshold cause FAIL."""

    def test_single_finding_at_threshold_fails(self) -> None:
        """A single finding exactly at the threshold should FAIL."""
        findings = [Finding(severity=Severity.HIGH, scanner="trivy")]
        result = evaluate_findings(findings, threshold=Severity.HIGH)
        assert result == BuildDecision.FAIL

    def test_single_finding_above_threshold_fails(self) -> None:
        """A single finding above the threshold should FAIL."""
        findings = [Finding(severity=Severity.CRITICAL, scanner="grype")]
        result = evaluate_findings(findings, threshold=Severity.HIGH)
        assert result == BuildDecision.FAIL

    def test_multiple_findings_all_above_threshold_fails(self) -> None:
        """Multiple findings all above threshold should FAIL."""
        findings = [
            Finding(severity=Severity.HIGH, scanner="trivy", description="CVE-2024-001"),
            Finding(severity=Severity.CRITICAL, scanner="grype", description="CVE-2024-002"),
        ]
        result = evaluate_findings(findings, threshold=Severity.MEDIUM)
        assert result == BuildDecision.FAIL

    def test_mixed_findings_one_above_threshold_fails(self) -> None:
        """If any finding is at or above threshold, the build should FAIL."""
        findings = [
            Finding(severity=Severity.LOW, scanner="sonarqube"),
            Finding(severity=Severity.MEDIUM, scanner="trivy"),
            Finding(severity=Severity.CRITICAL, scanner="grype"),
        ]
        result = evaluate_findings(findings, threshold=Severity.HIGH)
        assert result == BuildDecision.FAIL


class TestEvaluateFindingsBelowThreshold:
    """Test cases where all findings are below threshold → PASS."""

    def test_single_finding_below_threshold_passes(self) -> None:
        """A single finding below the threshold should PASS."""
        findings = [Finding(severity=Severity.LOW, scanner="trivy")]
        result = evaluate_findings(findings, threshold=Severity.MEDIUM)
        assert result == BuildDecision.PASS

    def test_multiple_findings_all_below_threshold_passes(self) -> None:
        """Multiple findings all below threshold should PASS."""
        findings = [
            Finding(severity=Severity.LOW, scanner="trivy"),
            Finding(severity=Severity.LOW, scanner="grype"),
            Finding(severity=Severity.MEDIUM, scanner="sonarqube"),
        ]
        result = evaluate_findings(findings, threshold=Severity.HIGH)
        assert result == BuildDecision.PASS

    def test_finding_one_level_below_threshold_passes(self) -> None:
        """A finding exactly one level below threshold should PASS."""
        findings = [Finding(severity=Severity.MEDIUM, scanner="trivy")]
        result = evaluate_findings(findings, threshold=Severity.HIGH)
        assert result == BuildDecision.PASS


class TestEvaluateFindingsEmpty:
    """Test cases with empty findings → PASS."""

    def test_empty_findings_passes(self) -> None:
        """Empty findings list should always PASS regardless of threshold."""
        result = evaluate_findings([], threshold=Severity.LOW)
        assert result == BuildDecision.PASS

    def test_empty_findings_with_critical_threshold_passes(self) -> None:
        """Empty findings with CRITICAL threshold should PASS."""
        result = evaluate_findings([], threshold=Severity.CRITICAL)
        assert result == BuildDecision.PASS


class TestEvaluateFindingsEdgeCases:
    """Edge cases for threshold evaluation."""

    def test_lowest_threshold_any_finding_fails(self) -> None:
        """With LOW threshold, even a LOW finding causes FAIL."""
        findings = [Finding(severity=Severity.LOW, scanner="trivy")]
        result = evaluate_findings(findings, threshold=Severity.LOW)
        assert result == BuildDecision.FAIL

    def test_critical_threshold_only_critical_fails(self) -> None:
        """With CRITICAL threshold, only CRITICAL findings cause FAIL."""
        findings = [
            Finding(severity=Severity.LOW, scanner="trivy"),
            Finding(severity=Severity.MEDIUM, scanner="grype"),
            Finding(severity=Severity.HIGH, scanner="sonarqube"),
        ]
        result = evaluate_findings(findings, threshold=Severity.CRITICAL)
        assert result == BuildDecision.PASS

    def test_finding_with_full_metadata(self) -> None:
        """Finding with all metadata fields populated should evaluate correctly."""
        findings = [
            Finding(
                severity=Severity.HIGH,
                scanner="trivy",
                description="CVE-2024-1234: Remote code execution",
                location="docker/simulator/Dockerfile:15",
            )
        ]
        result = evaluate_findings(findings, threshold=Severity.HIGH)
        assert result == BuildDecision.FAIL


class TestFindingsAboveThreshold:
    """Tests for the findings_above_threshold helper function."""

    def test_returns_only_findings_at_or_above(self) -> None:
        """Should return only findings meeting or exceeding the threshold."""
        findings = [
            Finding(severity=Severity.LOW, scanner="a"),
            Finding(severity=Severity.MEDIUM, scanner="b"),
            Finding(severity=Severity.HIGH, scanner="c"),
            Finding(severity=Severity.CRITICAL, scanner="d"),
        ]
        result = findings_above_threshold(findings, threshold=Severity.HIGH)
        assert len(result) == 2
        assert all(f.severity >= Severity.HIGH for f in result)

    def test_returns_empty_when_none_above(self) -> None:
        """Should return empty list when no findings meet threshold."""
        findings = [
            Finding(severity=Severity.LOW, scanner="a"),
            Finding(severity=Severity.MEDIUM, scanner="b"),
        ]
        result = findings_above_threshold(findings, threshold=Severity.HIGH)
        assert result == []

    def test_returns_empty_for_empty_findings(self) -> None:
        """Should return empty list for empty input."""
        result = findings_above_threshold([], threshold=Severity.LOW)
        assert result == []
