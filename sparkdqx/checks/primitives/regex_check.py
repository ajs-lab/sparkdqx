"""
sparkdqx.checks.primitives.regex_check
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Regular expression pattern validation — the primitive that semantic checks
(EmailCheck, URLCheck, UUIDCheck, etc.) delegate to.

Publisher : ajslab
Author    : ajslab
Product   : ajslab-sparkdqx
"""

from __future__ import annotations

import re

import pyspark.sql.functions as F
from pyspark.sql import Column

from sparkdqx.core.annotations import dq_pillar
from sparkdqx.core.constants import Pillar, Severity
from sparkdqx.core.models import BaseCheck


@dq_pillar(Pillar.CONFORMITY)
class RegexCheck(BaseCheck):
    """Assert that a string column matches (or does not match) a regex pattern.

    Default pillar is ``CONFORMITY`` — user can override via ``pillar_override``
    when the check semantically belongs to another pillar (e.g. TIMELINESS for
    date format patterns).

    Parameters
    ----------
    column:
        Target column name.
    pattern:
        Java-compatible regex pattern string (Spark uses Java regex engine).
    negate:
        When ``True``, the check passes when the pattern does NOT match.
    """

    default_pillar = Pillar.CONFORMITY

    def __init__(
        self,
        *,
        column: str,
        pattern: str,
        negate: bool = False,
        severity: Severity = Severity.ERROR,
        pillar_override=None,
    ) -> None:
        super().__init__(column=column, severity=severity, pillar_override=pillar_override)
        self.pattern = pattern
        self.negate = negate

    @property
    def check_id(self) -> str:
        return "matches_regex"

    def predicate_expr(self) -> Column:
        # rlike uses Spark's Java regex engine — fully Catalyst-native, no UDF
        match_expr = F.col(self.column).rlike(self.pattern)
        # null-safe: null values fail the check (use with IsNotNullCheck for null-safe)
        null_safe = F.col(self.column).isNotNull()
        if self.negate:
            return null_safe & ~match_expr
        return null_safe & match_expr

    def error_expr(self) -> Column:
        verb = "matches" if self.negate else "does not match"
        return F.lit(
            f"Column '{self.column}' value {verb} required pattern: {self.pattern}"
        )

    def validate_params(self) -> None:
        if not self.column:
            raise ValueError("RegexCheck requires 'column' to be set.")
        if not self.pattern:
            raise ValueError("RegexCheck requires a non-empty 'pattern'.")
        # Validate using Python re — catches most invalid patterns.
        # Note: Spark uses Java regex; minor differences exist but this catches
        # the vast majority of typos and invalid patterns.
        try:
            re.compile(self.pattern)
        except re.error as exc:
            raise ValueError(
                f"RegexCheck on '{self.column}': invalid regex pattern "
                f"'{self.pattern}': {exc}"
            ) from exc
