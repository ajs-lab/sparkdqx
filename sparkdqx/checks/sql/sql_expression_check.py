"""
sparkdqx.checks.sql.sql_expression_check
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Universal escape-hatch check using a raw Spark SQL expression.

Default pillar: ``VALIDITY`` (user can override via ``pillar_override``).
If no pillar is provided, a ``ValidationWarning`` is emitted by ``RuleValidator``.

Publisher : ajslab
Author    : ajslab
Product   : ajslab-sparkdqx
"""

from __future__ import annotations

import pyspark.sql.functions as F
from pyspark.sql import Column
from pyspark.sql.functions import expr

from sparkdqx.core.constants import Pillar, Severity
from sparkdqx.core.models import BaseCheck


class SQLExpressionCheck(BaseCheck):
    """Assert that a Spark SQL expression evaluates to ``True`` for valid rows.

    This check is the universal extensibility primitive — anything Spark SQL
    supports can be expressed here: window functions, cross-column arithmetic,
    UDFs registered in the session, Delta-specific functions, etc.

    Default pillar is ``VALIDITY``. Strongly recommended to set ``pillar_override``
    to the most appropriate pillar for accurate reporting.

    Parameters
    ----------
    expression:
        Valid Spark SQL boolean expression string.
        Must evaluate to a boolean Column. E.g. ``"revenue > 0 AND region IS NOT NULL"``.
    error_message:
        Human-readable description of the failure surfaced in ``_dqx_errors``.
    pillar_override:
        Explicit ``Pillar`` enum value. Defaults to ``Pillar.VALIDITY``.
    """

    default_pillar = Pillar.VALIDITY

    def __init__(
        self,
        *,
        expression: str,
        error_message: str = "",
        column: None = None,
        severity: Severity = Severity.ERROR,
        pillar_override=None,
    ) -> None:
        super().__init__(column=None, severity=severity, pillar_override=pillar_override)
        self.expression = expression
        self.error_message = error_message or f"SQL expression failed: {expression}"

    @property
    def check_id(self) -> str:
        return "sql_expression"

    def predicate_expr(self) -> Column:
        return expr(self.expression)

    def error_expr(self) -> Column:
        return F.lit(self.error_message)

    def validate_params(self) -> None:
        if not self.expression or not self.expression.strip():
            raise ValueError("SQLExpressionCheck requires a non-empty 'expression'.")
