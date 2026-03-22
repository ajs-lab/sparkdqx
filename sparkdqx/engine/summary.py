"""
sparkdqx.engine.summary
~~~~~~~~~~~~~~~~~~~~~~~~
``validation_summary()`` — count-only execution mode.

Triggers exactly ONE Spark Action (a single ``.agg()`` call) to collect
pass/fail counts per check.  No quarantine annotation, no error columns.

Publisher : ajslab  |  Product : ajslab-sparkdqx
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from typing import List

import pyspark.sql.functions as F
from pyspark.sql import DataFrame

from sparkdqx.core.constants import Severity
from sparkdqx.core.models import BaseCheck, CheckResult, PillarResult, ValidationSummary


def validation_summary(
    df: DataFrame,
    checks: List[BaseCheck],
    *,
    suite_name: str = "default",
) -> ValidationSummary:
    """Run all ERROR checks in count-only mode.

    Triggers a single Spark ``.agg()`` Action to collect per-check fail counts.
    No quarantine routing, no error column projection.

    Suitable for:
    - Monitoring dashboards
    - CI pipeline gates
    - Scheduled health checks

    Parameters
    ----------
    df:
        Source DataFrame.
    checks:
        List of ``BaseCheck`` instances. Only ``Severity.ERROR`` checks are
        evaluated — WARNING checks are ignored in this mode.
    suite_name:
        Suite name embedded in the returned ``ValidationSummary``.

    Returns
    -------
    ValidationSummary
        Populated Python dataclass with per-check and pillar-level counts.
    """
    error_checks = [c for c in checks if c.severity == Severity.ERROR]
    if not error_checks:
        return _empty_summary(suite_name)

    # Build one agg expression per check: count rows where predicate fails.
    # Also build a combined OR expression to get the exact quarantine count
    # (rows failing at least one check) — all within the single .agg() Action.
    agg_exprs = [F.count("*").alias("__total__")]

    any_fail_expr = F.lit(False)
    for i, check in enumerate(error_checks):
        fail_col = f"__fail_{i}__"
        predicate_fail = ~check.predicate_expr()
        agg_exprs.append(
            F.sum(F.when(predicate_fail, 1).otherwise(0)).alias(fail_col)
        )
        any_fail_expr = any_fail_expr | predicate_fail

    # Exact quarantine count: rows that failed at least one check
    agg_exprs.append(
        F.sum(F.when(any_fail_expr, 1).otherwise(0)).alias("__quarantine__")
    )

    # Single Action — one .agg() call
    row = df.agg(*agg_exprs).collect()[0]
    total = row["__total__"] or 0
    quarantine_count = int(row["__quarantine__"] or 0)
    pass_count = total - quarantine_count

    check_results = []
    pillar_map: dict = {}

    for i, check in enumerate(error_checks):
        fail_count = int(row[f"__fail_{i}__"] or 0)
        cr = CheckResult(
            check_id=check.check_id,
            column=check.column,
            severity=check.severity,
            pillars=check.pillars,
            pass_count=total - fail_count,
            fail_count=fail_count,
        )
        check_results.append(cr)

        for pillar in check.pillars:
            pr = pillar_map.setdefault(pillar, PillarResult(pillar=pillar, tested=True))
            pr.pass_count += total - fail_count
            pr.fail_count += fail_count

    return ValidationSummary(
        run_id=str(uuid.uuid4()),
        suite_name=suite_name,
        run_ts=datetime.now(tz=timezone.utc).replace(tzinfo=None),
        total_rows=total,
        pass_count=pass_count,
        quarantine_count=quarantine_count,
        check_results=check_results,
        pillar_coverage=pillar_map,
    )


def _empty_summary(suite_name: str) -> ValidationSummary:
    return ValidationSummary(
        run_id=str(uuid.uuid4()),
        suite_name=suite_name,
        run_ts=datetime.now(tz=timezone.utc).replace(tzinfo=None),
        total_rows=0,
        pass_count=0,
        quarantine_count=0,
    )
