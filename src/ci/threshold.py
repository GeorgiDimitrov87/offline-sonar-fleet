"""CI severity threshold logic for security scan findings.

Evaluates scan findings against a configured severity threshold to determine
whether the CI build should PASS or FAIL. The pipeline continues all scans
regardless of findings, then applies this threshold check at the end.

Requirements: 10.5, 10.6
"""

from __future__ import annotations

from enum import IntEnum, Enum
from dataclasses import dataclass
from typing import Sequence


class Severity(IntEnum):
    """Security finding severity levels, ordered from lowest to highest."""

    LOW = 1
    MEDIUM = 2
    HIGH = 3
    CRITICAL = 4


class BuildDecision(str, Enum):
    """CI build decision after evaluating findings against threshold."""

    PASS = "PASS"
    FAIL = "FAIL"


@dataclass(frozen=True)
class Finding:
    """A single security scan finding with a severity level."""

    severity: Severity
    scanner: str = ""
    description: str = ""
    location: str = ""


def evaluate_findings(
    findings: Sequence[Finding],
    threshold: Severity,
) -> BuildDecision:
    """Evaluate security scan findings against a severity threshold.

    Returns PASS if no findings have severity at or above the threshold.
    Returns FAIL if any finding has severity at or above the threshold.
    Empty findings always return PASS.

    Args:
        findings: List of scan findings from all security scanners.
        threshold: The minimum severity level that triggers a build failure.

    Returns:
        BuildDecision.PASS or BuildDecision.FAIL
    """
    for finding in findings:
        if finding.severity >= threshold:
            return BuildDecision.FAIL
    return BuildDecision.PASS


def findings_above_threshold(
    findings: Sequence[Finding],
    threshold: Severity,
) -> list[Finding]:
    """Return all findings at or above the given severity threshold.

    Useful for reporting which findings caused a build failure.

    Args:
        findings: List of scan findings from all security scanners.
        threshold: The minimum severity level to filter by.

    Returns:
        List of findings that meet or exceed the threshold.
    """
    return [f for f in findings if f.severity >= threshold]
