"""
sparkdqx.io.rule_loader
~~~~~~~~~~~~~~~~~~~~~~~~
Load quality rules from YAML, JSON, or Python dict/list.
All formats normalise to List[BaseCheck].

Publisher : ajslab  |  Product : ajslab-sparkdqx
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List, Union

import yaml

from sparkdqx.core.constants import Pillar, Severity
from sparkdqx.core.models import BaseCheck
from sparkdqx.rules.registry import get_registry, register_check


def _parse_check(rule: Dict[str, Any], index: int) -> BaseCheck:
    """Parse a single rule dict into a BaseCheck instance."""
    registry = get_registry()
    check_id = rule.get("check_id")
    if not check_id:
        raise ValueError(f"Rule at index {index} is missing 'check_id'.")

    cls = registry.get(check_id)
    if cls is None:
        raise ValueError(
            f"Unknown check_id '{check_id}' at index {index}. "
            f"Available: {sorted(registry.keys())}"
        )

    severity = Severity.from_string(rule.get("severity", "ERROR"))
    pillar_raw = rule.get("pillar")
    pillar_override = Pillar.from_string(pillar_raw) if pillar_raw else None
    column = rule.get("column")
    params = rule.get("params") or {}

    kwargs: Dict[str, Any] = {
        "severity": severity,
        "pillar_override": pillar_override,
    }

    if check_id == "sql_expression":
        kwargs["expression"] = rule.get("expression", "")
        kwargs["error_message"] = rule.get("error_message", "")
    else:
        if column:
            kwargs["column"] = column
        if "null_equivalents" in params:
            kwargs["null_equivalents"] = params["null_equivalents"]
        if "min" in params:
            kwargs["min_val"] = params["min"]
        if "max" in params:
            kwargs["max_val"] = params["max"]
        if "pattern" in params:
            kwargs["pattern"] = params["pattern"]
        if "allowed_values" in params:
            kwargs["allowed_values"] = params["allowed_values"]
        if "min_length" in params:
            kwargs["min_length"] = params["min_length"]
        if "max_length" in params:
            kwargs["max_length"] = params["max_length"]
        if "op" in params:
            kwargs["op"] = params["op"]
        if "value" in params:
            kwargs["value"] = params["value"]
        if check_id == "not_in_set":
            kwargs["negate"] = True

    return cls(**kwargs)


class RuleLoader:
    """Load quality rules from YAML, JSON, or Python dict."""

    @staticmethod
    def from_yaml(path: Union[str, Path]) -> List[BaseCheck]:
        """Load rules from a YAML file."""
        with open(path, "r", encoding="utf-8") as f:
            data = yaml.safe_load(f)
        return RuleLoader.from_dict(data)

    @staticmethod
    def from_json(path: Union[str, Path]) -> List[BaseCheck]:
        """Load rules from a JSON file."""
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        return RuleLoader.from_dict(data)

    @staticmethod
    def from_dict(data: Union[Dict, List]) -> List[BaseCheck]:
        """Load rules from a Python dict or list.

        Accepts either::

            {"suite": "name", "checks": [...]}
            [...]
        """
        if isinstance(data, list):
            rules = data
        elif isinstance(data, dict):
            rules = data.get("checks", [])
        else:
            raise TypeError(f"Expected dict or list, got {type(data).__name__}")
        return [_parse_check(rule, i) for i, rule in enumerate(rules)]

    @staticmethod
    def register_check(check_id: str, cls: type) -> None:
        """Register a custom check class by check_id for use in YAML/JSON."""
        register_check(check_id, cls)
