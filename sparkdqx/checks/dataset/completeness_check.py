"""
sparkdqx.checks.dataset.completeness_check
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Assert a column's non-null rate meets a minimum threshold.

Publisher : ajslab  |  Product : ajslab-sparkdqx
"""
from __future__ import annotations

import pyspark.sql.functions as F
from pyspark.sql import DataFrame

from sparkdqx.checks.dataset.results import DatasetCheckResult
from sparkdqx.core.annotations import dq_pillar
from sparkdqx.core.constants import Pillar, Severity


@dq_pillar(Pillar.COMPLETENESS)
class CompletenessCheck:
    """Assert a column's non-null rate meets a minimum threshold."""

    check_id = "has_completeness"

    def __init__(self, *, column: str, threshold: float = 1.0, severity: Severity = Severity.ERROR):
        self.column = column
        self.threshold = threshold
        self.severity = severity

    def run(self, df: DataFrame) -> DatasetCheckResult:
        total = df.count()
        if total == 0:
            return DatasetCheckResult(
                check_id=self.check_id, passed=True, severity=self.severity,
                metric_value=1.0, message="Dataset is empty — completeness is 100%",
            )
        non_null = df.filter(F.col(self.column).isNotNull()).count()
        rate = non_null / total
        return DatasetCheckResult(
            check_id=self.check_id,
            passed=rate >= self.threshold,
            severity=self.severity,
            metric_value=rate,
            message=(
                f"Column '{self.column}' completeness {rate:.2%} "
                f"{'meets' if rate >= self.threshold else 'below'} "
                f"threshold {self.threshold:.2%}"
            ),
        )
