"""
sparkdqx.io.rule_builder
~~~~~~~~~~~~~~~~~~~~~~~~~
Fluent Python API for constructing quality rules programmatically.

Publisher : ajslab  |  Product : ajslab-sparkdqx
"""
from __future__ import annotations

from typing import List, Optional

from sparkdqx.core.constants import Pillar, Severity
from sparkdqx.core.models import BaseCheck


class RuleBuilder:
    """Fluent API for constructing quality rules.

    Examples
    --------
    ::

        rules = (
            RuleBuilder()
            .add_not_null("customer_id", null_equivalents=["N/A", ""])
            .add_range("age", min_val=0, max_val=130)
            .add_email("email", severity=Severity.WARNING)
            .add_sql("revenue > 0", pillar=Pillar.VALIDITY)
            .build()
        )
    """

    def __init__(self) -> None:
        self._checks: List[BaseCheck] = []

    def add(self, check: BaseCheck) -> "RuleBuilder":
        """Add a pre-constructed BaseCheck instance."""
        self._checks.append(check)
        return self

    def add_not_null(
        self,
        column: str,
        null_equivalents: Optional[List[str]] = None,
        severity: Severity = Severity.ERROR,
    ) -> "RuleBuilder":
        from sparkdqx.checks.primitives.null_check import IsNotNullCheck
        return self.add(IsNotNullCheck(
            column=column, null_equivalents=null_equivalents, severity=severity,
        ))

    def add_range(
        self,
        column: str,
        min_val=None,
        max_val=None,
        severity: Severity = Severity.ERROR,
    ) -> "RuleBuilder":
        from sparkdqx.checks.primitives.range_check import RangeCheck
        return self.add(RangeCheck(
            column=column, min_val=min_val, max_val=max_val, severity=severity,
        ))

    def add_regex(
        self,
        column: str,
        pattern: str,
        severity: Severity = Severity.ERROR,
        pillar: Optional[Pillar] = None,
    ) -> "RuleBuilder":
        from sparkdqx.checks.primitives.regex_check import RegexCheck
        return self.add(RegexCheck(
            column=column, pattern=pattern, severity=severity, pillar_override=pillar,
        ))

    def add_email(self, column: str, severity: Severity = Severity.ERROR) -> "RuleBuilder":
        from sparkdqx.checks.semantic.email_check import EmailCheck
        return self.add(EmailCheck(column=column, severity=severity))

    def add_uuid(self, column: str, severity: Severity = Severity.ERROR) -> "RuleBuilder":
        from sparkdqx.checks.semantic.uuid_check import UUIDCheck
        return self.add(UUIDCheck(column=column, severity=severity))

    def add_in_set(
        self, column: str, allowed_values: List, severity: Severity = Severity.ERROR,
    ) -> "RuleBuilder":
        from sparkdqx.checks.primitives.allowed_values_check import AllowedValuesCheck
        return self.add(AllowedValuesCheck(
            column=column, allowed_values=allowed_values, severity=severity,
        ))

    def add_uniqueness(
        self, columns: List[str], severity: Severity = Severity.ERROR,
    ) -> "RuleBuilder":
        from sparkdqx.checks.dataset.uniqueness_check import UniquenessCheck
        return self.add(UniquenessCheck(columns=columns, severity=severity))

    def add_sql(
        self,
        expression: str,
        error_message: str = "",
        pillar: Optional[Pillar] = None,
        severity: Severity = Severity.ERROR,
    ) -> "RuleBuilder":
        from sparkdqx.checks.sql.sql_expression_check import SQLExpressionCheck
        return self.add(SQLExpressionCheck(
            expression=expression,
            error_message=error_message,
            severity=severity,
            pillar_override=pillar,
        ))

    def build(self) -> List[BaseCheck]:
        """Return the constructed list of checks."""
        return list(self._checks)
