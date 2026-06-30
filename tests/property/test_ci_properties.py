"""Property-based tests for CI severity threshold decision logic.

Property 13: Security Severity Threshold Decision
For any security scan finding with a severity level and a configured severity
threshold, if the finding's severity is at or above the threshold then the CI
build decision function SHALL return FAIL; if all findings are below the
threshold then it SHALL return PASS.

Validates: Requirements 10.5
"""

from __future__ import annotations

from hypothesis import given, settings
from hypothesis import strategies as st

from src.ci.threshold import BuildDecision, Finding, Severity, evaluate_findings


# --- Hypothesis strategies ---

severity_strategy = st.sampled_from(list(Severity))

scanner_strategy = st.text(
    alphabet=st.characters(whitelist_categories=("Lu", "Ll", "Nd"), whitelist_characters="_-"),
    min_size=1,
    max_size=20,
)

description_strategy = st.text(min_size=0, max_size=50)

location_strategy = st.text(
    alphabet=st.characters(whitelist_categories=("Lu", "Ll", "Nd"), whitelist_characters="/:._-"),
    min_size=0,
    max_size=40,
)


@st.composite
def finding_strategy(draw: st.DrawFn, severity: Severity | None = None) -> Finding:
    """Generate a Finding with a specific or random severity."""
    sev = severity if severity is not None else draw(severity_strategy)
    return Finding(
        severity=sev,
        scanner=draw(scanner_strategy),
        description=draw(description_strategy),
        location=draw(location_strategy),
    )


@st.composite
def findings_with_at_least_one_above(
    draw: st.DrawFn, threshold: Severity
) -> list[Finding]:
    """Generate a finding list where at least one finding is >= threshold."""
    # Generate some random findings (may be above or below)
    other_findings = draw(
        st.lists(finding_strategy(), min_size=0, max_size=10)
    )
    # Guarantee at least one finding at or above threshold
    above_severity = draw(
        st.sampled_from([s for s in Severity if s >= threshold])
    )
    guaranteed_finding = draw(finding_strategy(severity=above_severity))
    # Insert the guaranteed finding at a random position
    all_findings = other_findings + [guaranteed_finding]
    draw(st.randoms()).shuffle(all_findings)
    return all_findings


@st.composite
def findings_all_below(draw: st.DrawFn, threshold: Severity) -> list[Finding]:
    """Generate a finding list where all findings are strictly below threshold."""
    below_severities = [s for s in Severity if s < threshold]
    if not below_severities:
        # No severity is below threshold (threshold is LOW=1), return empty
        return []
    return draw(
        st.lists(
            finding_strategy(severity=draw(st.sampled_from(below_severities))),
            min_size=1,
            max_size=10,
        )
    )


# ============================================================================
# Property 13: Security Severity Threshold Decision — FAIL case
# ============================================================================


@given(
    threshold=severity_strategy,
    data=st.data(),
)
@settings(max_examples=200)
def test_findings_at_or_above_threshold_produce_fail(
    threshold: Severity, data: st.DataObject
):
    """Feature: nanot-sonar-fleet, Property 13: Security Severity Threshold Decision

    For any finding list containing at least one finding with severity >= threshold,
    evaluate_findings SHALL return FAIL.

    **Validates: Requirements 10.5**
    """
    findings = data.draw(findings_with_at_least_one_above(threshold))

    result = evaluate_findings(findings, threshold)

    assert result == BuildDecision.FAIL, (
        f"Expected FAIL when findings contain severity >= {threshold.name}, "
        f"got {result}. Findings: {[(f.severity.name) for f in findings]}"
    )


# ============================================================================
# Property 13: Security Severity Threshold Decision — PASS case (all below)
# ============================================================================


@given(
    data=st.data(),
)
@settings(max_examples=200)
def test_findings_all_below_threshold_produce_pass(data: st.DataObject):
    """Feature: nanot-sonar-fleet, Property 13: Security Severity Threshold Decision

    For any finding list where ALL findings have severity strictly below the
    threshold, evaluate_findings SHALL return PASS.

    **Validates: Requirements 10.5**
    """
    # Choose a threshold that allows findings below it (MEDIUM or higher)
    threshold = data.draw(
        st.sampled_from([s for s in Severity if s > Severity.LOW])
    )
    findings = data.draw(findings_all_below(threshold))

    result = evaluate_findings(findings, threshold)

    assert result == BuildDecision.PASS, (
        f"Expected PASS when all findings are below {threshold.name}, "
        f"got {result}. Findings: {[(f.severity.name) for f in findings]}"
    )


# ============================================================================
# Property 13: Security Severity Threshold Decision — Empty findings PASS
# ============================================================================


@given(threshold=severity_strategy)
@settings(max_examples=200)
def test_empty_findings_always_pass(threshold: Severity):
    """Feature: nanot-sonar-fleet, Property 13: Security Severity Threshold Decision

    For any threshold, an empty finding list SHALL always produce PASS.

    **Validates: Requirements 10.5**
    """
    result = evaluate_findings([], threshold)

    assert result == BuildDecision.PASS, (
        f"Expected PASS for empty findings with threshold {threshold.name}, "
        f"got {result}"
    )
