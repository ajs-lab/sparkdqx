"""
sparkdqx.checks.primitives.range_check
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Numeric and date range validation.

Publisher : ajslab
Author    : ajslab
Product   : ajslab-sparkdqx
"""

from __future__ import annotations

from typing import Any, Optional

import pyspark.sql.functions as F
from pyspark.sql import Column

from sparkdqx.core.annotations import dq_pillar
from sparkdqx.core.constants import Pillar, Severity
from sparkdqx.core.models import BaseCheck


@dq_pillar(Pillar.VALIDITY)
class RangeCheck(BaseCheck):
    """Assert that a numeric or date column value falls within [min, max].

    Parameters
    ----------
    column:
        Target column name.
    min_val:
        Minimum value (inclusive by default). Pass ``None`` for no lower bound.
    max_val:
        Maximum value (inclusive by default). Pass ``None`` for no upper bound.
    inclusive_min / inclusive_max:
        Control whether the boundary is inclusive (default) or exclusive.
    """

    default_pillar = Pillar.VALIDITY

    def __init__(
        self,
        *,
        column: str,
        min_val: Optional[Any] = None,
        max_val: Optional[Any] = None,
        inclusive_min: bool = True,
        inclusive_max: bool = True,
        severity: Severity = Severity.ERROR,
        pillar_override=None,
    ) -> None:
        super().__init__(column=column, severity=severity, pillar_override=pillar_override)
        self.min_val = min_val
        self.max_val = max_val
        self.inclusive_min = inclusive_min
        self.inclusive_max = inclusive_max

    @property
    def check_id(self) -> str:
        return "value_between"

    def predicate_expr(self) -> Column:
        c = F.col(self.column)
        expr = F.lit(True)
        if self.min_val is not None:
            expr = expr & (c >= self.min_val if self.inclusive_min else c > self.min_val)
        if self.max_val is not None:
            expr = expr & (c <= self.max_val if self.inclusive_max else c < self.max_val)
        return expr

    def error_expr(self) -> Column:
        parts = []
        lo_sym = ">=" if self.inclusive_min else ">"
        hi_sym = "<=" if self.inclusive_max else "<"
        if self.min_val is not None:
            parts.append(f"{lo_sym} {self.min_val}")
        if self.max_val is not None:
            parts.append(f"{hi_sym} {self.max_val}")
        constraint = " and ".join(parts) if parts else "unbounded"
        return F.concat(
            F.lit(f"Column '{self.column}' value "),
            F.col(self.column).cast("string"),
            F.lit(f" violates range constraint: {constraint}"),
        )

    def validate_params(self) -> None:
        if not self.column:
            raise ValueError("RangeCheck requires 'column' to be set.")
        if self.min_val is not None and self.max_val is not None:
            if self.min_val > self.max_val:
                raise ValueError(
                    f"RangeCheck on '{self.column}': min_val ({self.min_val}) "
                    f"must be <= max_val ({self.max_val})."
                )
            if self.min_val == self.max_val and self.inclusive_min and self.inclusive_max:
                raise ValueError(
                    f"RangeCheck on '{self.column}': min_val == max_val "
                    f"({self.min_val}) — this only passes the single exact value. "
                    "Use AllowedValuesCheck for exact-value checks."
                )
