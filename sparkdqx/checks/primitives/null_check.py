"""
sparkdqx.checks.primitives.null_check
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Null / missing value checks with configurable null-equivalent values.

Publisher : ajslab
Author    : ajslab
Product   : ajslab-sparkdqx
"""

from __future__ import annotations

from typing import List, Optional

import pyspark.sql.functions as F
from pyspark.sql import Column

from sparkdqx.core.annotations import dq_pillar
from sparkdqx.core.constants import Pillar, Severity
from sparkdqx.core.models import BaseCheck


@dq_pillar(Pillar.COMPLETENESS)
class NotNullCheck(BaseCheck):
    """Assert that a column value is not null and not a null-equivalent.

    Parameters
    ----------
    column:
        Target column name.
    null_equivalents:
        List of string values to treat as null e.g. ``["N/A", "null", ""]``.
        Values are compared after casting the column to string.
        The check uses a single Catalyst ``isin`` expression — no UDF.
    severity:
        ``Severity.ERROR`` (default) routes failures to quarantine.
        ``Severity.WARNING`` annotates only in diagnostic mode.
    """

    default_pillar = Pillar.COMPLETENESS

    def __init__(
        self,
        *,
        column: str,
        null_equivalents: Optional[List[str]] = None,
        severity: Severity = Severity.ERROR,
        pillar_override=None,
    ) -> None:
        super().__init__(column=column, severity=severity, pillar_override=pillar_override)
        self.null_equivalents: List[str] = null_equivalents or []

    @property
    def check_id(self) -> str:
        return "is_not_null"

    def predicate_expr(self) -> Column:
        base = F.col(self.column).isNotNull()
        if self.null_equivalents:
            # Cast to string for comparison so numeric columns work too.
            # isNotNull() short-circuits before isin() for true nulls.
            return base & ~F.col(self.column).cast("string").isin(self.null_equivalents)
        return base

    def error_expr(self) -> Column:
        return F.lit(
            f"Column '{self.column}' is null or a null-equivalent value"
            + (f" {self.null_equivalents}" if self.null_equivalents else "")
        )

    def validate_params(self) -> None:
        if not self.column:
            raise ValueError("IsNotNullCheck requires 'column' to be set.")
        if self.null_equivalents and any(v is None for v in self.null_equivalents):
            raise ValueError(
                "null_equivalents should not contain Python None — "
                "use the empty string '' to match empty strings."
            )


@dq_pillar(Pillar.COMPLETENESS)
class NullCheck(BaseCheck):
    """Assert that a column value IS null (used for conditional/exclusive checks)."""

    default_pillar = Pillar.COMPLETENESS

    def __init__(
        self,
        *,
        column: str,
        severity: Severity = Severity.ERROR,
        pillar_override=None,
    ) -> None:
        super().__init__(column=column, severity=severity, pillar_override=pillar_override)

    @property
    def check_id(self) -> str:
        return "is_null"

    def predicate_expr(self) -> Column:
        return F.col(self.column).isNull()

    def error_expr(self) -> Column:
        return F.lit(f"Column '{self.column}' is expected to be null but has a value")
