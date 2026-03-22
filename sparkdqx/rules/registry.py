"""
sparkdqx.io.registry
~~~~~~~~~~~~~~~~~~~~~
Maps check_id strings to check classes.
Used by RuleLoader when parsing YAML / JSON / dict rules.

Publisher : ajslab  |  Product : ajslab-sparkdqx
"""
from __future__ import annotations

from typing import Dict, Optional


def build_registry() -> Dict[str, type]:
    """Build and return the default check_id → class mapping."""
    from sparkdqx.checks.primitives import (
        AllowedValuesCheck, ComparisonCheck, NotNullCheck,
        NullCheck, LengthCheck, RangeCheck, RegexCheck,
    )
    from sparkdqx.checks.semantic import (
        EmailCheck, IPv4Check, NonNegativeCheck, NotEmptyCheck,
        PositiveCheck, PhoneCheck, URLCheck, USPostalCodeCheck, UUIDCheck,
    )
    from sparkdqx.checks.sql import SQLExpressionCheck

    return {
        "is_not_null": NotNullCheck,
        "is_null": NullCheck,
        "value_between": RangeCheck,
        "matches_regex": RegexCheck,
        "comparison": ComparisonCheck,
        "string_length": LengthCheck,
        "in_set": AllowedValuesCheck,
        "not_in_set": AllowedValuesCheck,
        "is_email": EmailCheck,
        "is_url": URLCheck,
        "is_uuid": UUIDCheck,
        "is_phone": PhoneCheck,
        "is_ipv4": IPv4Check,
        "is_us_postal_code": USPostalCodeCheck,
        "is_positive": PositiveCheck,
        "is_non_negative": NonNegativeCheck,
        "is_not_empty": NotEmptyCheck,
        "sql_expression": SQLExpressionCheck,
    }


_REGISTRY: Optional[Dict[str, type]] = None


def get_registry() -> Dict[str, type]:
    """Return the shared registry, building it on first call.

    Plugin checks discovered via ``sparkdqx.checks`` entry_points are merged in
    on the first call so they are available in YAML/JSON rule loading.
    """
    global _REGISTRY
    if _REGISTRY is None:
        _REGISTRY = build_registry()
        # Merge plugin registrations discovered via entry_points.
        # Plugins do NOT override built-in check_ids.
        try:
            from sparkdqx.plugins.registry import PluginRegistry
            PluginRegistry.load()
            for check_id, cls in PluginRegistry._registry.items():
                if check_id not in _REGISTRY:
                    _REGISTRY[check_id] = cls
        except Exception:
            pass  # fail-soft: plugins missing should not block built-ins
    return _REGISTRY


def register_check(check_id: str, cls: type) -> None:
    """Register a custom check class under a check_id string."""
    get_registry()[check_id] = cls
