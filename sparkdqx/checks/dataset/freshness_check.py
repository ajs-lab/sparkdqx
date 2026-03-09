"""
sparkdqx.checks.dataset.freshness_check
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Assert the most recent timestamp in a column is within a time threshold.

Publisher : ajslab  |  Product : ajslab-sparkdqx
"""
from __future__ import annotations

from datetime import datetime, timezone

import pyspark.sql.functions as F
from pyspark.sql import DataFrame

from sparkdqx.checks.dataset.results import DatasetCheckResult
from sparkdqx.core.annotations import dq_pillar
from sparkdqx.core.constants import Pillar, Severity


@dq_pillar(Pillar.TIMELINESS)
class FreshnessCheck:
    """Assert that max(column) is not older than max_age_hours from now.

    Parameters
    ----------
    column:
        Date or timestamp column.
    max_age_hours:
        Maximum acceptable age in hours.
    """

    check_id = "has_data_freshness"

    def __init__(self, *, column: str, max_age_hours: float, severity: Severity = Severity.ERROR):
        self.column = column
        self.max_age_hours = max_age_hours
        self.severity = severity

    def run(self, df: DataFrame) -> DatasetCheckResult:
        row = df.agg(F.max(F.col(self.column)).alias("max_ts")).collect()[0]
        max_ts = row["max_ts"]
        if max_ts is None:
            return DatasetCheckResult(
                check_id=self.check_id, passed=False, severity=self.severity,
                metric_value=None,
                message=f"Column '{self.column}' has no non-null values — cannot check freshness",
            )
        now = datetime.now(tz=timezone.utc).replace(tzinfo=None)
        age_hours = (now - max_ts).total_seconds() / 3600
        return DatasetCheckResult(
            check_id=self.check_id,
            passed=age_hours <= self.max_age_hours,
            severity=self.severity,
            metric_value=age_hours,
            message=(
                f"Column '{self.column}' max value is {age_hours:.1f}h old "
                f"({'within' if age_hours <= self.max_age_hours else 'exceeds'} "
                f"{self.max_age_hours}h threshold)"
            ),
        )
