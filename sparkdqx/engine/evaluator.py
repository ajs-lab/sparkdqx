"""
sparkdqx.engine.evaluator
~~~~~~~~~~~~~~~~~~~~~~~~~~
``DQEngine`` — the main entry point for batch DataFrame evaluation.

No Spark Actions are triggered inside ``engine.run()``.
The returned ``DQResult`` contains lazy DataFrames.

Publisher : ajslab
Author    : ajslab
Product   : ajslab-sparkdqx
"""

from __future__ import annotations

from typing import List, Optional

from pyspark.sql import DataFrame

from sparkdqx.core.constants import Pillar
from sparkdqx.core.models import BaseCheck
from sparkdqx.engine.predicate_engine import DQResult, PredicateEngine


class DQEngine:
    """Batch data quality engine.

    Parameters
    ----------
    checks:
        List of ``BaseCheck`` instances defining the quality suite.
    suite_name:
        Human-readable name for the suite (appears in summaries and logs).
    default_null_equivalents:
        Suite-wide null equivalents applied to all ``NotNullCheck`` instances
        that do not define their own ``null_equivalents``.
    validation_mode:
        ``"strict"`` (default) — raises ``RuleValidationError`` on validation errors.
        ``"warn"`` — logs errors, attempts execution.
        ``"skip"`` — bypasses validation entirely.
    """

    def __init__(
        self,
        checks: List[BaseCheck],
        *,
        suite_name: str = "default",
        default_null_equivalents: Optional[List[str]] = None,
        validation_mode: str = "strict",
    ) -> None:
        self.checks = checks
        self.suite_name = suite_name
        self.default_null_equivalents = default_null_equivalents or []
        self.validation_mode = validation_mode

        self._apply_default_null_equivalents()

        if validation_mode != "skip":
            self._validate()

    def run(self, df: DataFrame, *, warnings: bool = False) -> DQResult:
        """Build pass and quarantine DataFrames from the source DataFrame.

        **No Spark Action is triggered.** Both output DataFrames are lazy.
        The caller decides when and how to materialise them.

        Parameters
        ----------
        df:
            Source DataFrame.
        warnings:
            ``False`` (default/production): WARNING checks are not evaluated.
            ``True`` (diagnostic): WARNING checks are evaluated and appended
            as ``_dqx_warnings`` struct-array columns on both output DataFrames.

        Returns
        -------
        DQResult
            Named tuple containing ``pass_df``, ``quarantine_df``, ``run_id``,
            and ``suite_name``.
        """
        engine = PredicateEngine(self.checks, suite_name=self.suite_name)
        return engine.build(df, warnings=warnings)

    # ------------------------------------------------------------------
    # Pillar introspection — pure Python, no Spark
    # ------------------------------------------------------------------

    def suite_pillars(self) -> dict:
        """Return dict mapping each covered Pillar to check_ids using it."""
        result: dict = {}
        for check in self.checks:
            for pillar in check.pillars:
                result.setdefault(pillar, []).append(
                    f"{check.check_id}__{check.column or 'dataset'}"
                )
        return result

    def uncovered_pillars(self) -> List[Pillar]:
        """Return pillars from the standard set that have zero checks defined."""
        standard = {
            Pillar.COMPLETENESS, Pillar.VALIDITY, Pillar.UNIQUENESS,
            Pillar.CONSISTENCY, Pillar.TIMELINESS, Pillar.CONFORMITY, Pillar.ACCURACY,
        }
        covered = set()
        for check in self.checks:
            covered.update(check.pillars)
        return sorted(standard - covered, key=lambda p: p.value)

    def checks_by_pillar(self) -> dict:
        """Return full check objects grouped by pillar."""
        result: dict = {}
        for check in self.checks:
            for pillar in check.pillars:
                result.setdefault(pillar, []).append(check)
        return result

    def assert_pillar_coverage(self, required_pillars: List[Pillar]) -> None:
        """Raise ``ValueError`` if any required pillar has zero checks defined.

        Useful as a CI gate before deploying a new suite.
        """
        covered = set()
        for check in self.checks:
            covered.update(check.pillars)
        missing = [p for p in required_pillars if p not in covered]
        if missing:
            raise ValueError(
                f"Suite '{self.suite_name}' missing required pillars: "
                f"{[p.value for p in missing]}"
            )

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _apply_default_null_equivalents(self) -> None:
        """Apply suite-level null equivalents to NotNullCheck instances
        that have not defined their own."""
        if not self.default_null_equivalents:
            return
        from sparkdqx.checks.primitives.null_check import NotNullCheck
        for check in self.checks:
            if isinstance(check, NotNullCheck) and not check.null_equivalents:
                check.null_equivalents = self.default_null_equivalents

    def _validate(self) -> None:
        """Run structural and semantic rule validation."""
        from sparkdqx.rules.rule_validator import RuleValidator
        result = RuleValidator(self.checks).validate()
        if not result.is_valid:
            if self.validation_mode == "strict":
                result.summary()
                raise ValueError(
                    f"Suite '{self.suite_name}' has {len(result.errors)} validation error(s). "
                    "Fix them or use validation_mode='warn' to bypass."
                )
            else:
                import logging
                logger = logging.getLogger("sparkdqx")
                for err in result.errors:
                    logger.warning("Rule validation error: %s", err)
