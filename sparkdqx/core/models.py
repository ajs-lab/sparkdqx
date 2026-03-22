"""
sparkdqx.core.models
~~~~~~~~~~~~~~~~~~~~
Core dataclasses and the ``BaseCheck`` abstract contract.

Publisher : ajslab
Author    : ajslab
Product   : ajslab-sparkdqx
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, ClassVar, Dict, List, Optional

from sparkdqx.core.annotations import get_pillars
from sparkdqx.core.constants import ErrorType, Pillar, Severity


# ---------------------------------------------------------------------------
# Check contract
# ---------------------------------------------------------------------------


class BaseCheck(ABC):
    """Abstract base class for all sparkdqx checks.

    Subclasses must implement ``predicate_expr`` and ``error_expr``.
    The engine calls ``validate_params`` during ``RuleValidator`` execution —
    override it to add check-specific parameter validation.

    Class variables
    ---------------
    default_pillar
        Fallback pillar used when no ``@dq_pillar`` annotation is present and
        the user has not provided an explicit ``pillar`` override in the rule
        definition. Subclasses should set this to the most appropriate pillar.
    """

    default_pillar: ClassVar[Pillar] = Pillar.CUSTOM

    def __init__(
        self,
        *,
        column: Optional[str] = None,
        severity: Severity = Severity.ERROR,
        pillar_override: Optional[Pillar] = None,
        params: Optional[Dict[str, Any]] = None,
    ) -> None:
        self.column = column
        self.severity = severity
        self._pillar_override = pillar_override
        self.params: Dict[str, Any] = params or {}

    # ------------------------------------------------------------------
    # Abstract interface
    # ------------------------------------------------------------------

    @property
    @abstractmethod
    def check_id(self) -> str:
        """Unique string identifier for this check type e.g. ``'is_not_null'``."""

    @abstractmethod
    def predicate_expr(self):  # -> pyspark.sql.Column
        """Return a Catalyst Column expression that evaluates to ``True`` for
        valid records.  This expression is evaluated for **every** row.
        No Python UDFs — must be a native PySpark/Catalyst expression.
        """

    @abstractmethod
    def error_expr(self):  # -> pyspark.sql.Column
        """Return a Catalyst Column expression describing the failure.
        Only materialised for rows where ``predicate_expr`` returned ``False``.
        """

    # ------------------------------------------------------------------
    # Pillar resolution
    # ------------------------------------------------------------------

    @property
    def pillars(self) -> List[Pillar]:
        """Resolved list of DQ pillars for this check instance.

        Resolution order:
        1. Explicit ``pillar_override`` passed at construction (from YAML/builder)
        2. ``@dq_pillar`` annotation on the class
        3. ``default_pillar`` class variable
        4. ``Pillar.CUSTOM``
        """
        if self._pillar_override is not None:
            return [self._pillar_override]
        annotated = get_pillars(type(self))
        if annotated:
            return annotated
        return [self.default_pillar]

    # ------------------------------------------------------------------
    # Param validation hook
    # ------------------------------------------------------------------

    def validate_params(self) -> None:
        """Validate check-specific parameters.

        Raise ``ValueError`` with a descriptive message if params are invalid.
        Called by ``RuleValidator`` before any Spark work begins.
        """

    # ------------------------------------------------------------------
    # Repr
    # ------------------------------------------------------------------

    def __repr__(self) -> str:
        col_part = f", column={self.column!r}" if self.column else ""
        return (
            f"{type(self).__name__}("
            f"check_id={self.check_id!r}"
            f"{col_part}"
            f", severity={self.severity.value}"
            f")"
        )


# ---------------------------------------------------------------------------
# Result dataclasses
# ---------------------------------------------------------------------------


@dataclass
class CheckResult:
    """Per-check execution result included in ``ValidationSummary``."""

    check_id: str
    column: Optional[str]
    severity: Severity
    pillars: List[Pillar]
    pass_count: int = 0
    fail_count: int = 0
    sample_errors: List[str] = field(default_factory=list)

    @property
    def total(self) -> int:
        return self.pass_count + self.fail_count

    @property
    def pass_rate(self) -> float:
        return self.pass_count / self.total if self.total > 0 else 1.0


@dataclass
class PillarResult:
    """Aggregated result for a single DQ pillar."""

    pillar: Pillar
    tested: bool = False
    pass_count: int = 0
    fail_count: int = 0

    @property
    def pass_rate(self) -> float:
        total = self.pass_count + self.fail_count
        return self.pass_count / total if total > 0 else 1.0


@dataclass
class ValidationSummary:
    """Summary of a sparkdqx suite execution.

    This is a plain Python dataclass — not a Spark DataFrame. It is populated
    after the user triggers a Spark Action on the result DataFrames (count-only
    mode) or returned immediately by ``validation_summary()``.
    """

    run_id: str
    suite_name: str
    run_ts: datetime
    total_rows: int
    pass_count: int
    quarantine_count: int
    check_results: List[CheckResult] = field(default_factory=list)
    pillar_coverage: Dict[Pillar, PillarResult] = field(default_factory=dict)

    def show(self) -> None:
        """Print a compact summary to stdout."""
        print(f"\n{'─' * 60}")
        print(f"  sparkdqx | ajslab-sparkdqx")
        print(f"  Suite      : {self.suite_name}")
        print(f"  Run ID     : {self.run_id}")
        print(f"  Run time   : {self.run_ts.isoformat()}")
        print(f"{'─' * 60}")
        print(f"  Total rows : {self.total_rows:,}")
        print(f"  Passed     : {self.pass_count:,}")
        print(f"  Quarantined: {self.quarantine_count:,}")
        if self.total_rows:
            rate = self.pass_count / self.total_rows * 100
            print(f"  Pass rate  : {rate:.1f}%")
        print(f"{'─' * 60}")
        print(f"  {'Check':<30} {'Col':<20} {'Pass':>8} {'Fail':>8}")
        print(f"  {'─'*30} {'─'*20} {'─'*8} {'─'*8}")
        for cr in self.check_results:
            col = cr.column or "(dataset)"
            print(
                f"  {cr.check_id:<30} {col:<20} "
                f"{cr.pass_count:>8,} {cr.fail_count:>8,}"
            )
        print(f"{'─' * 60}\n")

    def to_dict(self) -> dict:
        return {
            "run_id": self.run_id,
            "suite_name": self.suite_name,
            "run_ts": self.run_ts.isoformat(),
            "total_rows": self.total_rows,
            "pass_count": self.pass_count,
            "quarantine_count": self.quarantine_count,
            "check_results": [
                {
                    "check_id": cr.check_id,
                    "column": cr.column,
                    "severity": cr.severity.value,
                    "pillars": [p.value for p in cr.pillars],
                    "pass_count": cr.pass_count,
                    "fail_count": cr.fail_count,
                    "pass_rate": cr.pass_rate,
                }
                for cr in self.check_results
            ],
            "pillar_coverage": {
                p.value: {
                    "tested": pr.tested,
                    "pass_count": pr.pass_count,
                    "fail_count": pr.fail_count,
                    "pass_rate": pr.pass_rate,
                }
                for p, pr in self.pillar_coverage.items()
            },
        }

    def to_json(self, indent: int = 2) -> str:
        """Serialise the summary to a JSON string."""
        import json
        return json.dumps(self.to_dict(), indent=indent)

    def to_html(self) -> str:
        """Render the summary as a simple HTML table string."""
        pass_rate = (
            f"{self.pass_count / self.total_rows * 100:.1f}%"
            if self.total_rows else "N/A"
        )
        rows = "".join(
            f"<tr><td>{cr.check_id}</td><td>{cr.column or '(dataset)'}</td>"
            f"<td>{cr.pass_count:,}</td><td>{cr.fail_count:,}</td>"
            f"<td>{cr.pass_rate * 100:.1f}%</td></tr>"
            for cr in self.check_results
        )
        return (
            f"<html><body>"
            f"<h2>sparkdqx – {self.suite_name}</h2>"
            f"<p>Run ID: {self.run_id} &nbsp;|&nbsp; {self.run_ts.isoformat()}</p>"
            f"<p>Total rows: {self.total_rows:,} &nbsp;|&nbsp; "
            f"Passed: {self.pass_count:,} &nbsp;|&nbsp; "
            f"Quarantined: {self.quarantine_count:,} &nbsp;|&nbsp; "
            f"Pass rate: {pass_rate}</p>"
            f"<table border='1' cellpadding='4' cellspacing='0'>"
            f"<thead><tr><th>Check</th><th>Column</th>"
            f"<th>Pass</th><th>Fail</th><th>Pass rate</th></tr></thead>"
            f"<tbody>{rows}</tbody>"
            f"</table></body></html>"
        )


# ---------------------------------------------------------------------------
# Rule validator result dataclasses
# ---------------------------------------------------------------------------


@dataclass
class ValidationError:
    """A rule definition error that must be fixed before execution."""

    rule_index: int
    check_id: str
    column: Optional[str]
    error_type: ErrorType
    message: str
    suggestion: str = ""

    def __str__(self) -> str:
        col = f" / {self.column}" if self.column else ""
        s = f"[{self.rule_index}] {self.check_id}{col}\n"
        s += f"    {self.error_type.value}: {self.message}"
        if self.suggestion:
            s += f"\n    Fix: {self.suggestion}"
        return s


@dataclass
class ValidationWarning:
    """A suspicious but non-blocking rule definition issue."""

    rule_index: int
    check_id: str
    message: str

    def __str__(self) -> str:
        return f"[{self.rule_index}] {self.check_id}: {self.message}"


@dataclass
class ValidatorResult:
    """Result of ``RuleValidator.validate()``."""

    errors: List[ValidationError] = field(default_factory=list)
    warnings: List[ValidationWarning] = field(default_factory=list)

    @property
    def is_valid(self) -> bool:
        return len(self.errors) == 0

    def summary(self) -> None:
        status = "VALID" if self.is_valid else f"INVALID — {len(self.errors)} error(s)"
        print(f"\n{'─' * 60}")
        print(f"  sparkdqx Rule Validation | ajslab-sparkdqx")
        print(f"  Status: {status}, {len(self.warnings)} warning(s)")
        print(f"{'─' * 60}")
        if self.errors:
            print("  ERRORS (must fix):")
            for e in self.errors:
                for line in str(e).splitlines():
                    print(f"  {line}")
        if self.warnings:
            print("  WARNINGS (review):")
            for w in self.warnings:
                print(f"  {w}")
        print(f"{'─' * 60}\n")
