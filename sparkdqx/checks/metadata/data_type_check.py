"""
sparkdqx.checks.metadata.data_type_check
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Assert columns have expected Spark SQL data types.
No Spark job — operates on df.schema only.

Publisher : ajslab  |  Product : ajslab-sparkdqx
"""
from __future__ import annotations

from typing import Dict

from pyspark.sql.types import StructType

from sparkdqx.checks.metadata.results import MetadataCheckResult
from sparkdqx.core.constants import Severity


class DataTypeCheck:
    """Assert columns have the expected Spark SQL data types.

    Parameters
    ----------
    expected_types:
        Dict mapping column name → expected DDL type string
        e.g. ``{"age": "integer", "name": "string"}``.
    """

    check_id = "has_dtypes"

    def __init__(self, *, expected_types: Dict[str, str], severity: Severity = Severity.ERROR):
        self.expected_types = {k.lower(): v.lower() for k, v in expected_types.items()}
        self.severity = severity

    def run(self, schema: StructType) -> MetadataCheckResult:
        schema_map = {f.name.lower(): f.dataType.simpleString().lower() for f in schema.fields}
        mismatches = []
        for col, expected in self.expected_types.items():
            actual = schema_map.get(col)
            if actual is None:
                mismatches.append(f"'{col}' not found in schema")
            elif actual != expected:
                mismatches.append(f"'{col}': expected {expected}, got {actual}")
        return MetadataCheckResult(
            check_id=self.check_id,
            passed=len(mismatches) == 0,
            severity=self.severity,
            message=(
                f"Type mismatches: {mismatches}" if mismatches
                else "All column types match"
            ),
        )
