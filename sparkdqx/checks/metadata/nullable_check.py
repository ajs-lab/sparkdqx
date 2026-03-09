"""
sparkdqx.checks.metadata.nullable_check
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Assert columns have the expected nullable flag.
No Spark job — operates on df.schema only.

Publisher : ajslab  |  Product : ajslab-sparkdqx
"""
from __future__ import annotations

from typing import List

from pyspark.sql.types import StructType

from sparkdqx.checks.metadata.results import MetadataCheckResult
from sparkdqx.core.constants import Severity


class NullableCheck:
    """Assert specified columns are non-nullable in the schema."""

    check_id = "has_nullable_flag"

    def __init__(self, *, non_nullable_columns: List[str], severity: Severity = Severity.ERROR):
        self.non_nullable_columns = non_nullable_columns
        self.severity = severity

    def run(self, schema: StructType) -> MetadataCheckResult:
        schema_map = {f.name: f.nullable for f in schema.fields}
        violations = []
        for col in self.non_nullable_columns:
            if col not in schema_map:
                violations.append(f"'{col}' not found in schema")
            elif schema_map[col]:
                violations.append(f"'{col}' is nullable but expected non-nullable")
        return MetadataCheckResult(
            check_id=self.check_id,
            passed=len(violations) == 0,
            severity=self.severity,
            message=(
                f"Nullable violations: {violations}" if violations
                else "Nullable flags are correct"
            ),
        )
