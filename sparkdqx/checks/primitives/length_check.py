"""
sparkdqx.checks.primitives.length_check
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
String length validation primitive.

Publisher : ajslab  |  Product : ajslab-sparkdqx
"""

from __future__ import annotations

from typing import Optional

import pyspark.sql.functions as F
from pyspark.sql import Column

from sparkdqx.core.annotations import dq_pillar
from sparkdqx.core.constants import Pillar, Severity
from sparkdqx.core.models import BaseCheck


@dq_pillar(Pillar.VALIDITY)
class LengthCheck(BaseCheck):
    """Assert string column length is within [min_length, max_length]."""

    default_pillar = Pillar.VALIDITY

    def __init__(
        self,
        *,
        column: str,
        min_length: Optional[int] = None,
        max_length: Optional[int] = None,
        severity: Severity = Severity.ERROR,
        pillar_override=None,
    ) -> None:
        super().__init__(column=column, severity=severity, pillar_override=pillar_override)
        self.min_length = min_length
        self.max_length = max_length

    @property
    def check_id(self) -> str:
        return "string_length"

    def predicate_expr(self) -> Column:
        length = F.length(F.col(self.column))
        expr = F.col(self.column).isNotNull()
        if self.min_length is not None:
            expr = expr & (length >= self.min_length)
        if self.max_length is not None:
            expr = expr & (length <= self.max_length)
        return expr

    def error_expr(self) -> Column:
        parts = []
        if self.min_length is not None:
            parts.append(f">= {self.min_length}")
        if self.max_length is not None:
            parts.append(f"<= {self.max_length}")
        constraint = ", ".join(parts)
        return F.concat(
            F.lit(f"Column '{self.column}' length "),
            F.length(F.col(self.column)).cast("string"),
            F.lit(f" violates length constraint: {constraint}"),
        )

    def validate_params(self) -> None:
        if self.min_length is not None and self.max_length is not None:
            if self.min_length > self.max_length:
                raise ValueError(
                    f"LengthCheck on '{self.column}': "
                    f"min_length ({self.min_length}) > max_length ({self.max_length})."
                )
