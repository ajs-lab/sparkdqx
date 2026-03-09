"""
sparkdqx.checks.dataset.results
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Result dataclass for dataset-level checks.

Publisher : ajslab  |  Product : ajslab-sparkdqx
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from sparkdqx.core.constants import Severity


@dataclass
class DatasetCheckResult:
    """Result of a single dataset-level check execution."""

    check_id: str
    passed: bool
    severity: Severity
    metric_value: Any
    message: str

    def __str__(self) -> str:
        status = "PASS" if self.passed else "FAIL"
        return f"[{status}] {self.check_id}: {self.message}"
