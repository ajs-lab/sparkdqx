"""
sparkdqx.checks.metadata.column_existence_check
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Assert that specified columns exist in the DataFrame schema.
No Spark job triggered — operates on df.schema only.

Publisher : ajslab  |  Product : ajslab-sparkdqx
"""
from __future__ import annotations

from typing import List

from pyspark.sql.types import StructType

from sparkdqx.checks.metadata.results import MetadataCheckResult
from sparkdqx.core.constants import Severity


class ColumnExistenceCheck:
    """Assert that all specified columns exist in the schema."""

    check_id = "has_columns"

    def __init__(self, *, columns: List[str], severity: Severity = Severity.ERROR) -> None:
        self.columns = columns
        self.severity = severity

    def run(self, schema: StructType) -> MetadataCheckResult:
        schema_cols = {f.name for f in schema.fields}
        missing = [c for c in self.columns if c not in schema_cols]
        return MetadataCheckResult(
            check_id=self.check_id,
            passed=len(missing) == 0,
            severity=self.severity,
            message=(
                f"Missing columns: {missing}" if missing
                else f"All columns present: {self.columns}"
            ),
        )
