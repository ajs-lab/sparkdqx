"""
sparkdqx.checks.metadata.results
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Result dataclass for metadata checks.

Publisher : ajslab  |  Product : ajslab-sparkdqx
"""
from __future__ import annotations

from dataclasses import dataclass

from sparkdqx.core.constants import Severity


@dataclass
class MetadataCheckResult:
    """Result of a single metadata check execution."""

    check_id: str
    passed: bool
    severity: Severity
    message: str

    def __str__(self) -> str:
        status = "PASS" if self.passed else "FAIL"
        return f"[{status}] {self.check_id}: {self.message}"
