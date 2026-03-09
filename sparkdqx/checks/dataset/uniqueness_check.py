"""
sparkdqx.checks.dataset.uniqueness_check
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Assert a column combination has no duplicate values.

Publisher : ajslab  |  Product : ajslab-sparkdqx
"""
from __future__ import annotations

from typing import List

from pyspark.sql import DataFrame

from sparkdqx.checks.dataset.results import DatasetCheckResult
from sparkdqx.core.annotations import dq_pillar
from sparkdqx.core.constants import Pillar, Severity


@dq_pillar(Pillar.UNIQUENESS)
class UniquenessCheck:
    """Assert that a combination of columns has no duplicate values."""

    check_id = "has_unique_columns"

    def __init__(self, *, columns: List[str], severity: Severity = Severity.ERROR) -> None:
        self.columns = columns
        self.severity = severity

    def run(self, df: DataFrame) -> DatasetCheckResult:
        total = df.count()
        distinct = df.select(self.columns).distinct().count()
        duplicates = total - distinct
        return DatasetCheckResult(
            check_id=self.check_id,
            passed=duplicates == 0,
            severity=self.severity,
            metric_value=duplicates,
            message=(
                f"{duplicates:,} duplicate rows on columns {self.columns}"
                if duplicates > 0
                else f"Columns {self.columns} are unique"
            ),
        )
