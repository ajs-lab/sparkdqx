"""
sparkdqx.checks.metadata.column_count_check
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Assert the schema has an expected number of columns.
No Spark job — operates on df.schema only.

Publisher : ajslab  |  Product : ajslab-sparkdqx
"""
from __future__ import annotations

from typing import Optional

from pyspark.sql.types import StructType

from sparkdqx.checks.metadata.results import MetadataCheckResult
from sparkdqx.core.constants import Severity


class ColumnCountCheck:
    """Assert that the schema column count is within [min_columns, max_columns]."""

    check_id = "has_column_count"

    def __init__(
        self,
        *,
        min_columns: Optional[int] = None,
        max_columns: Optional[int] = None,
        severity: Severity = Severity.ERROR,
    ) -> None:
        self.min_columns = min_columns
        self.max_columns = max_columns
        self.severity = severity

    def run(self, schema: StructType) -> MetadataCheckResult:
        count = len(schema.fields)
        passed = True
        msg_parts = []
        if self.min_columns is not None and count < self.min_columns:
            passed = False
            msg_parts.append(f"expected >= {self.min_columns} columns, got {count}")
        if self.max_columns is not None and count > self.max_columns:
            passed = False
            msg_parts.append(f"expected <= {self.max_columns} columns, got {count}")
        return MetadataCheckResult(
            check_id=self.check_id,
            passed=passed,
            severity=self.severity,
            message="; ".join(msg_parts) if msg_parts else f"Column count {count} is valid",
        )
