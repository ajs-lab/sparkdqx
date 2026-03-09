"""
sparkdqx.checks.metadata.runner
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Helper to execute a list of metadata checks against a DataFrame schema.

Publisher : ajslab  |  Product : ajslab-sparkdqx
"""
from __future__ import annotations

from typing import List, TYPE_CHECKING

from pyspark.sql import DataFrame

from sparkdqx.checks.metadata.results import MetadataCheckResult

if TYPE_CHECKING:
    from sparkdqx.checks.metadata.column_existence_check import ColumnExistenceCheck


def run_metadata_checks(checks: list, df: DataFrame) -> List[MetadataCheckResult]:
    """Execute all metadata checks against the DataFrame schema.

    No Spark job is triggered — only ``df.schema`` is accessed.

    Parameters
    ----------
    checks:
        List of metadata check instances (ColumnExistenceCheck, DataTypeCheck, etc.).
    df:
        DataFrame whose schema is inspected.

    Returns
    -------
    List[MetadataCheckResult]
    """
    return [c.run(df.schema) for c in checks]
