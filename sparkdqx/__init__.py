"""
sparkdqx
~~~~~~~~
Predicate-first data quality for Apache Spark — batch and streaming.

Publisher : ajslab
Author    : ajslab
Product   : ajslab-sparkdqx
License   : Apache-2.0

Quick start::

    from sparkdqx import DQEngine, RuleLoader

    rules = RuleLoader.from_yaml("rules.yaml")
    engine = DQEngine(rules, suite_name="my_suite")

    result = engine.run(df)                          # lazy — no Spark job yet
    result.pass_df.write.format("delta").save(...)   # user triggers execution
    result.quarantine_df.write.format("delta").save(...)

    # Diagnostic mode — compute warnings (not for production)
    result = engine.run(df, warnings=True)
"""

__version__ = "0.1.0"
__author__ = "ajslab"
__publisher__ = "ajslab"
__product__ = "ajslab-sparkdqx"
__license__ = "Apache-2.0"

# Core
from sparkdqx.core.constants import ErrorType, Pillar, Severity
from sparkdqx.core.models import BaseCheck, ValidationSummary

# Engine
from sparkdqx.engine.evaluator import DQEngine
from sparkdqx.engine.predicate_engine import DQResult
from sparkdqx.engine.streaming import StreamingDQEngine
from sparkdqx.engine.summary import validation_summary

# IO
from sparkdqx.rules import RuleBuilder, RuleLoader

# Checks — primitives
from sparkdqx.checks.primitives import (
    AllowedValuesCheck,
    ComparisonCheck,
    NotNullCheck,
    NullCheck,
    LengthCheck,
    RangeCheck,
    RegexCheck,
)

# Checks — semantic
from sparkdqx.checks.semantic import (
    EmailCheck,
    IPv4Check,
    NonNegativeCheck,
    NotEmptyCheck,
    PositiveCheck,
    PhoneCheck,
    URLCheck,
    USPostalCodeCheck,
    UUIDCheck,
)

# Checks — sql
from sparkdqx.checks.sql import SQLExpressionCheck

# Checks — metadata & dataset
from sparkdqx.checks.metadata import (
    ColumnCountCheck,
    ColumnExistenceCheck,
    DataTypeCheck,
    NullableCheck,
    run_metadata_checks,
)
from sparkdqx.checks.dataset import (
    CompletenessCheck,
    FreshnessCheck,
    RowCountCheck,
    UniquenessCheck,
    run_dataset_checks,
)

# Plugins
from sparkdqx.plugins import PluginRegistry


def configure(
    default_null_equivalents=None,
) -> None:
    """Set global library defaults.

    Parameters
    ----------
    default_null_equivalents:
        Values treated as null across all ``IsNotNullCheck`` instances
        library-wide (lowest priority — overridden by suite-level and
        per-check settings).
    """
    import sparkdqx._config as _cfg
    if default_null_equivalents is not None:
        _cfg.DEFAULT_NULL_EQUIVALENTS = list(default_null_equivalents)


__all__ = [
    # version
    "__version__", "__author__", "__publisher__", "__product__",
    # constants
    "Pillar", "Severity", "ErrorType",
    # engine
    "DQEngine", "DQResult", "StreamingDQEngine", "validation_summary",
    # io
    "RuleLoader", "RuleBuilder",
    # primitives
    "AllowedValuesCheck", "ComparisonCheck", "NotNullCheck", "NullCheck",
    "LengthCheck", "RangeCheck", "RegexCheck",
    # semantic
    "EmailCheck", "IPv4Check", "NonNegativeCheck", "NotEmptyCheck",
    "PositiveCheck", "PhoneCheck", "URLCheck", "USPostalCodeCheck", "UUIDCheck",
    # sql
    "SQLExpressionCheck",
    # metadata
    "ColumnCountCheck", "ColumnExistenceCheck", "DataTypeCheck",
    "NullableCheck", "run_metadata_checks",
    # dataset
    "CompletenessCheck", "FreshnessCheck", "RowCountCheck",
    "UniquenessCheck", "run_dataset_checks",
    # plugins
    "PluginRegistry",
    # config
    "configure",
    # models
    "BaseCheck", "ValidationSummary",
]
