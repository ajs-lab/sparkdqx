"""
sparkdqx.checks.dataset.row_count_check
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Assert dataset row count is within expected bounds.

Publisher : ajslab  |  Product : ajslab-sparkdqx
"""
from __future__ import annotations

from typing import Optional

from pyspark.sql import DataFrame

from sparkdqx.checks.dataset.results import DatasetCheckResult
from sparkdqx.core.annotations import dq_pillar
from sparkdqx.core.constants import Pillar, Severity


@dq_pillar(Pillar.COMPLETENESS)
class RowCountCheck:
    """Assert that the dataset row count falls within expected bounds."""

    check_id = "has_row_count_between"

    def __init__(
        self,
        *,
        min_count: Optional[int] = None,
        max_count: Optional[int] = None,
        severity: Severity = Severity.ERROR,
    ) -> None:
        self.min_count = min_count
        self.max_count = max_count
        self.severity = severity

    def run(self, df: DataFrame) -> DatasetCheckResult:
        count = df.count()
        parts = []
        passed = True
        if self.min_count is not None and count < self.min_count:
            passed = False
            parts.append(f"count {count:,} < min {self.min_count:,}")
        if self.max_count is not None and count > self.max_count:
            passed = False
            parts.append(f"count {count:,} > max {self.max_count:,}")
        return DatasetCheckResult(
            check_id=self.check_id,
            passed=passed,
            severity=self.severity,
            metric_value=count,
            message="; ".join(parts) if parts else f"Row count {count:,} is within bounds",
        )
