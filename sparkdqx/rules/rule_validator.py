"""
sparkdqx.io.rule_validator
~~~~~~~~~~~~~~~~~~~~~~~~~~~
``RuleValidator`` — first-class validation pipeline stage.

Catches structural, semantic, and schema errors in rule definitions
before any Spark work begins. Surfaces actionable error messages with
fix suggestions.

Publisher : ajslab
Author    : ajslab
Product   : ajslab-sparkdqx
"""

from __future__ import annotations

from typing import List, Optional

from sparkdqx.core.constants import ErrorType, Pillar, Severity
from sparkdqx.core.models import (
    BaseCheck,
    ValidatorResult,
    ValidationError,
    ValidationWarning,
)


class RuleValidator:
    """Validates a list of ``BaseCheck`` instances before engine execution.

    Validation categories
    ---------------------
    STRUCTURAL
        Rule definition is malformed (missing fields, unknown check_id, bad enum).
        No DataFrame required.
    SEMANTIC
        Rule is structurally valid but logically wrong (min > max, empty set).
        No DataFrame required.
    SCHEMA
        Rule references columns that do not exist in the DataFrame.
        Requires a DataFrame.

    Examples
    --------
    ::

        result = RuleValidator(rules).validate()
        result = RuleValidator(rules).validate(df=df)   # + schema checks
        result.summary()
    """

    def __init__(self, checks: List[BaseCheck]) -> None:
        self.checks = checks

    def validate(self, df=None) -> ValidatorResult:
        """Run all applicable validation checks.

        Parameters
        ----------
        df:
            Optional Spark DataFrame. Required for schema-level checks.

        Returns
        -------
        ValidatorResult
            Contains ``.errors``, ``.warnings``, and ``.is_valid``.
        """
        result = ValidatorResult()

        for i, check in enumerate(self.checks):
            self._check_structural(i, check, result)
            self._check_semantic(i, check, result)
            self._check_warnings(i, check, result)

        if df is not None:
            schema_cols = {f.name for f in df.schema.fields}
            for i, check in enumerate(self.checks):
                self._check_schema(i, check, schema_cols, result)

        self._check_suite_level(result)
        return result

    # ------------------------------------------------------------------
    # Structural checks
    # ------------------------------------------------------------------

    def _check_structural(self, i: int, check: BaseCheck, result: ValidatorResult) -> None:
        cid = getattr(check, "check_id", None) or f"check[{i}]"

        if not check.column and self._requires_column(check):
            result.errors.append(ValidationError(
                rule_index=i, check_id=cid, column=None,
                error_type=ErrorType.STRUCTURAL,
                message="Row-level check requires 'column' to be set.",
                suggestion="Add column='your_column_name' to the check definition.",
            ))

        # Validate severity is a real Severity enum value
        if not isinstance(check.severity, Severity):
            result.errors.append(ValidationError(
                rule_index=i, check_id=cid, column=check.column,
                error_type=ErrorType.STRUCTURAL,
                message=f"Invalid severity value '{check.severity}'.",
                suggestion="Use Severity.ERROR or Severity.WARNING.",
            ))

        # Validate pillar override if provided
        if check._pillar_override is not None:
            if not isinstance(check._pillar_override, Pillar):
                result.errors.append(ValidationError(
                    rule_index=i, check_id=cid, column=check.column,
                    error_type=ErrorType.STRUCTURAL,
                    message=f"Invalid pillar value '{check._pillar_override}'.",
                    suggestion=f"Use one of: {[p.name for p in Pillar]}",
                ))

        # SQLExpressionCheck must have a non-empty expression
        from sparkdqx.checks.sql.sql_expression_check import SQLExpressionCheck
        if isinstance(check, SQLExpressionCheck):
            if not getattr(check, "expression", "").strip():
                result.errors.append(ValidationError(
                    rule_index=i, check_id=cid, column=None,
                    error_type=ErrorType.STRUCTURAL,
                    message="SQLExpressionCheck requires a non-empty 'expression'.",
                    suggestion="Add expression='your SQL boolean expression'.",
                ))
        # end structural

    # ------------------------------------------------------------------
    # Semantic checks
    # ------------------------------------------------------------------

    def _check_semantic(self, i: int, check: BaseCheck, result: ValidatorResult) -> None:
        cid = getattr(check, "check_id", None) or f"check[{i}]"
        try:
            check.validate_params()
        except ValueError as exc:
            result.errors.append(ValidationError(
                rule_index=i, check_id=cid, column=check.column,
                error_type=ErrorType.SEMANTIC,
                message=str(exc),
                suggestion="Review the check parameters.",
            ))

        # Null equivalents containing None
        null_eq = getattr(check, "null_equivalents", None)
        if null_eq and any(v is None for v in null_eq):
            result.errors.append(ValidationError(
                rule_index=i, check_id=cid, column=check.column,
                error_type=ErrorType.SEMANTIC,
                message="null_equivalents list contains Python None.",
                suggestion="Use the empty string '' to match empty strings instead.",
            ))

    # ------------------------------------------------------------------
    # Schema checks (require DataFrame)
    # ------------------------------------------------------------------

    def _check_schema(
        self, i: int, check: BaseCheck, schema_cols: set, result: ValidatorResult
    ) -> None:
        cid = getattr(check, "check_id", None) or f"check[{i}]"
        if check.column and check.column not in schema_cols:
            available = sorted(schema_cols)
            result.errors.append(ValidationError(
                rule_index=i, check_id=cid, column=check.column,
                error_type=ErrorType.SCHEMA,
                message=f"Column '{check.column}' does not exist in DataFrame schema.",
                suggestion=f"Available columns: {available}",
            ))

    # ------------------------------------------------------------------
    # Warnings (valid but suspicious)
    # ------------------------------------------------------------------

    def _check_warnings(self, i: int, check: BaseCheck, result: ValidatorResult) -> None:
        cid = getattr(check, "check_id", None) or f"check[{i}]"

        # SQL check with no explicit pillar tag
        from sparkdqx.checks.sql.sql_expression_check import SQLExpressionCheck
        if isinstance(check, SQLExpressionCheck) and check._pillar_override is None:
            result.warnings.append(ValidationWarning(
                rule_index=i, check_id=cid,
                message=(
                    "No pillar tag set — defaulting to VALIDITY. "
                    "Consider adding pillar=Pillar.YOUR_PILLAR for accurate reporting."
                ),
            ))

        # Plugin check defaulting to CUSTOM
        if check.pillars == [Pillar.CUSTOM]:
            result.warnings.append(ValidationWarning(
                rule_index=i, check_id=cid,
                message="Pillar resolved to CUSTOM — add a @dq_pillar annotation or pillar= parameter.",
            ))

        # Large null_equivalents list
        null_eq = getattr(check, "null_equivalents", None)
        if null_eq and len(null_eq) > 20:
            result.warnings.append(ValidationWarning(
                rule_index=i, check_id=cid,
                message=(
                    f"null_equivalents has {len(null_eq)} values — this adds an isin() "
                    "check per row. Consider reducing the list if performance is a concern."
                ),
            ))

    # ------------------------------------------------------------------
    # Suite-level checks
    # ------------------------------------------------------------------

    def _check_suite_level(self, result: ValidatorResult) -> None:
        if not self.checks:
            result.warnings.append(ValidationWarning(
                rule_index=-1, check_id="suite",
                message="Suite has zero checks defined.",
            ))
            return

        error_checks = [c for c in self.checks if c.severity == Severity.ERROR]
        if not error_checks:
            result.warnings.append(ValidationWarning(
                rule_index=-1, check_id="suite",
                message="Suite has no ERROR-severity checks — only warnings defined.",
            ))

        # Duplicate check_id + column combinations
        seen: set = set()
        for i, check in enumerate(self.checks):
            key = (check.check_id, check.column, check.severity)
            if key in seen:
                result.warnings.append(ValidationWarning(
                    rule_index=i, check_id=check.check_id,
                    message=(
                        f"Duplicate check: check_id='{check.check_id}' "
                        f"column='{check.column}' severity='{check.severity.value}'"
                    ),
                ))
            seen.add(key)

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _requires_column(check: BaseCheck) -> bool:
        """Return True for check types that are row-level and need a column."""
        from sparkdqx.checks.primitives import (
            AllowedValuesCheck, ComparisonCheck, NotNullCheck,
            NullCheck, LengthCheck, RangeCheck, RegexCheck,
        )
        row_level_types = (
            AllowedValuesCheck, ComparisonCheck, NotNullCheck,
            NullCheck, LengthCheck, RangeCheck, RegexCheck,
        )
        return isinstance(check, row_level_types)
