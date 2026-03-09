"""
sparkdqx.core.constants
~~~~~~~~~~~~~~~~~~~~~~~
Shared enumerations for the sparkdqx library.

Publisher : ajslab
Author    : ajslab
Product   : ajslab-sparkdqx
"""

from __future__ import annotations

from enum import Enum


class Pillar(str, Enum):
    """Data quality pillars.

    Each check is annotated with one or more pillars so that the reporting
    layer can aggregate results by DQ dimension without any changes to check
    implementations.

    ``CUSTOM`` is the explicit catch-all for checks that have not been
    classified — plugin checks default here until the plugin author adds
    a proper annotation.
    """

    COMPLETENESS = "Completeness"
    VALIDITY = "Validity"
    UNIQUENESS = "Uniqueness"
    CONSISTENCY = "Consistency"
    TIMELINESS = "Timeliness"
    CONFORMITY = "Conformity"
    ACCURACY = "Accuracy"
    CUSTOM = "Custom"

    @classmethod
    def from_string(cls, value: str) -> "Pillar":
        """Case-insensitive lookup from a string (used when parsing YAML/JSON)."""
        normalised = value.strip().upper()
        for member in cls:
            if member.name == normalised:
                return member
        valid = ", ".join(m.name for m in cls)
        raise ValueError(
            f"Unknown pillar '{value}'. Valid values are: {valid}"
        )


class Severity(str, Enum):
    """Check severity level.

    ``ERROR`` checks route failing rows to the quarantine DataFrame.
    ``WARNING`` checks annotate rows but do not quarantine them (opt-in, diagnostic
    mode only — see ``warnings`` parameter on ``DQEngine.run``).
    """

    ERROR = "ERROR"
    WARNING = "WARNING"

    @classmethod
    def from_string(cls, value: str) -> "Severity":
        normalised = value.strip().upper()
        for member in cls:
            if member.name == normalised:
                return member
        raise ValueError(
            f"Unknown severity '{value}'. Valid values are: ERROR, WARNING"
        )


class ErrorType(str, Enum):
    """Categories of rule validation errors surfaced by ``RuleValidator``."""

    STRUCTURAL = "STRUCTURAL"
    SEMANTIC = "SEMANTIC"
    SCHEMA = "SCHEMA"
