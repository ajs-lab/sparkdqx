"""
sparkdqx.checks.primitives.comparison_check
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Scalar comparison check primitive.

Publisher : ajslab  |  Product : ajslab-sparkdqx
"""

from __future__ import annotations

from typing import Any

import pyspark.sql.functions as F
from pyspark.sql import Column

from sparkdqx.core.annotations import dq_pillar
from sparkdqx.core.constants import Pillar, Severity
from sparkdqx.core.models import BaseCheck

_OPS = {">", "<", ">=", "<=", "==", "!="}


@dq_pillar(Pillar.VALIDITY)
class ComparisonCheck(BaseCheck):
    """Assert ``column op value`` e.g. ``age > 0``.

    Parameters
    ----------
    op : str
        One of ``>``, ``<``, ``>=``, ``<=``, ``==``, ``!=``.
    value :
        The scalar value to compare against.
    """

    default_pillar = Pillar.VALIDITY

    def __init__(
        self,
        *,
        column: str,
        op: str,
        value: Any,
        severity: Severity = Severity.ERROR,
        pillar_override=None,
    ) -> None:
        super().__init__(column=column, severity=severity, pillar_override=pillar_override)
        if op not in _OPS:
            raise ValueError(f"ComparisonCheck: unsupported op '{op}'. Use one of {_OPS}.")
        self.op = op
        self.value = value

    @property
    def check_id(self) -> str:
        return "comparison"

    def predicate_expr(self) -> Column:
        c = F.col(self.column)
        op_map = {
            ">": c.__gt__,
            "<": c.__lt__,
            ">=": c.__ge__,
            "<=": c.__le__,
            "==": c.__eq__,
            "!=": c.__ne__,
        }
        return op_map[self.op](self.value)

    def error_expr(self) -> Column:
        return F.concat(
            F.lit(f"Column '{self.column}' value "),
            F.col(self.column).cast("string"),
            F.lit(f" failed comparison: {self.op} {self.value}"),
        )
