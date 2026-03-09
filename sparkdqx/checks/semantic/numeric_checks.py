"""
sparkdqx.checks.semantic.numeric_checks
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Numeric and string semantic checks composed from primitives.

Publisher : ajslab  |  Product : ajslab-sparkdqx
"""
from __future__ import annotations

import pyspark.sql.functions as F

from sparkdqx.checks.primitives.comparison_check import ComparisonCheck
from sparkdqx.checks.primitives.length_check import LengthCheck
from sparkdqx.checks.primitives.null_check import NotNullCheck
from sparkdqx.core.annotations import dq_pillar
from sparkdqx.core.constants import Pillar, Severity
from sparkdqx.core.models import BaseCheck


@dq_pillar(Pillar.VALIDITY)
class PositiveCheck(BaseCheck):
    """Assert column value > 0."""

    default_pillar = Pillar.VALIDITY

    def __init__(self, *, column: str, severity: Severity = Severity.ERROR, pillar_override=None):
        super().__init__(column=column, severity=severity, pillar_override=pillar_override)
        self._delegate = ComparisonCheck(column=column, op=">", value=0, severity=severity)

    @property
    def check_id(self) -> str:
        return "is_positive"

    def predicate_expr(self):
        return self._delegate.predicate_expr()

    def error_expr(self):
        return F.concat(
            F.lit(f"Column '{self.column}' value "),
            F.col(self.column).cast("string"),
            F.lit(" must be positive (> 0)"),
        )

    def validate_params(self) -> None:
        pass


@dq_pillar(Pillar.VALIDITY)
class NonNegativeCheck(BaseCheck):
    """Assert column value >= 0."""

    default_pillar = Pillar.VALIDITY

    def __init__(self, *, column: str, severity: Severity = Severity.ERROR, pillar_override=None):
        super().__init__(column=column, severity=severity, pillar_override=pillar_override)
        self._delegate = ComparisonCheck(column=column, op=">=", value=0, severity=severity)

    @property
    def check_id(self) -> str:
        return "is_non_negative"

    def predicate_expr(self):
        return self._delegate.predicate_expr()

    def error_expr(self):
        return F.concat(
            F.lit(f"Column '{self.column}' value "),
            F.col(self.column).cast("string"),
            F.lit(" must be non-negative (>= 0)"),
        )

    def validate_params(self) -> None:
        pass


@dq_pillar(Pillar.COMPLETENESS)
class NotEmptyCheck(BaseCheck):
    """Assert column is not null and has length >= 1."""

    default_pillar = Pillar.COMPLETENESS

    def __init__(self, *, column: str, severity: Severity = Severity.ERROR, pillar_override=None):
        super().__init__(column=column, severity=severity, pillar_override=pillar_override)
        self._null = NotNullCheck(column=column, severity=severity)
        self._len = LengthCheck(column=column, min_length=1, severity=severity)

    @property
    def check_id(self) -> str:
        return "is_not_empty"

    def predicate_expr(self):
        return self._null.predicate_expr() & self._len.predicate_expr()

    def error_expr(self):
        return F.lit(f"Column '{self.column}' is null or empty")

    def validate_params(self) -> None:
        pass
