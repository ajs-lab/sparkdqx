"""
sparkdqx.checks.primitives.allowed_values_check
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Set membership check primitive.

Publisher : ajslab  |  Product : ajslab-sparkdqx
"""

from __future__ import annotations

from typing import List

import pyspark.sql.functions as F
from pyspark.sql import Column

from sparkdqx.core.annotations import dq_pillar
from sparkdqx.core.constants import Pillar, Severity
from sparkdqx.core.models import BaseCheck


@dq_pillar(Pillar.VALIDITY)
class AllowedValuesCheck(BaseCheck):
    """Assert column value is in (or not in) a fixed set.

    Parameters
    ----------
    allowed_values:
        List of permitted values.
    negate:
        When ``True``, the check passes when the value is NOT in the set.
    """

    default_pillar = Pillar.VALIDITY

    def __init__(
        self,
        *,
        column: str,
        allowed_values: List,
        negate: bool = False,
        severity: Severity = Severity.ERROR,
        pillar_override=None,
    ) -> None:
        super().__init__(column=column, severity=severity, pillar_override=pillar_override)
        self.allowed_values = allowed_values
        self.negate = negate

    @property
    def check_id(self) -> str:
        return "in_set" if not self.negate else "not_in_set"

    def predicate_expr(self) -> Column:
        membership = F.col(self.column).isin(self.allowed_values)
        return ~membership if self.negate else membership

    def error_expr(self) -> Column:
        verb = "is in" if self.negate else "is not in"
        display = str(self.allowed_values[:5])
        if len(self.allowed_values) > 5:
            display = display[:-1] + ", ...]"
        return F.concat(
            F.lit(f"Column '{self.column}' value "),
            F.col(self.column).cast("string"),
            F.lit(f" {verb} allowed set {display}"),
        )

    def validate_params(self) -> None:
        if not self.allowed_values:
            raise ValueError(
                f"AllowedValuesCheck on '{self.column}': allowed_values must not be empty."
            )
