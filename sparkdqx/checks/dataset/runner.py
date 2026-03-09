"""
sparkdqx.checks.dataset.runner
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Helper to execute a list of dataset checks against a DataFrame.

Publisher : ajslab  |  Product : ajslab-sparkdqx
"""
from __future__ import annotations

from typing import List

from pyspark.sql import DataFrame

from sparkdqx.checks.dataset.results import DatasetCheckResult


def run_dataset_checks(checks: list, df: DataFrame) -> List[DatasetCheckResult]:
    """Execute all dataset checks. Each may trigger a Spark aggregation.

    Parameters
    ----------
    checks:
        List of dataset check instances.
    df:
        Source DataFrame.
    """
    return [c.run(df) for c in checks]
