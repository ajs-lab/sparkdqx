<p align="center">
  <img src="docs/assets/ajslab-logo.png" alt="ajslab — Data & AI Lab" width="220"/>
</p>

<h1 align="center">ajslab-sparkdqx</h1>
<p align="center"><b>Predicate-First Data Quality for Apache Spark</b></p>
<p align="center">
  <i>Publisher: ajslab &nbsp;|&nbsp; Author: ajslab &nbsp;|&nbsp; License: Apache-2.0</i>
</p>

---

## Overview

`sparkdqx` (`ajslab-sparkdqx`) is a production-grade, lightweight Apache Spark data quality library. It provides a composable, predicate-first framework for validating data at the **metadata**, **row**, and **dataset** tiers, supporting both batch DataFrames and Structured Streaming pipelines.

## Key Design Principles

- **Predicate-first** — error computation only runs on failing rows, never the full dataset
- **Lazy evaluation** — `engine.run()` returns unevaluated DataFrames; no Spark job is triggered until the user decides
- **Binary split** — `pass_df ∪ quarantine_df = source_df` (guaranteed, no rows lost)
- **Warnings are opt-in** — WARNING checks are only computed when `warnings=True` (diagnostic mode)
- **DQ pillar annotations** — every check is tagged with one or more DQ pillars for structured reporting
- **Metadata checks without Spark** — schema-level checks operate on `df.schema` only
- **No Python UDFs** — all Column expressions are Catalyst-native

## Installation

```bash
pip install ajslab-sparkdqx
```

## Quick Start

```python
from sparkdqx import DQEngine, RuleLoader, RuleBuilder
from sparkdqx.core.constants import Severity, Pillar

# Option 1: load rules from YAML
rules = RuleLoader.from_yaml("rules.yaml")

# Option 2: build rules with fluent API
rules = (
    RuleBuilder()
    .add_not_null("customer_id", null_equivalents=["N/A", "null", ""])
    .add_range("age", min_val=0, max_val=130)
    .add_email("email", severity=Severity.WARNING)
    .add_sql("revenue >= 0", error_message="Revenue must be non-negative",
             pillar=Pillar.VALIDITY)
    .build()
)

# Run — no Spark job triggered here
engine = DQEngine(rules, suite_name="customer_dq")
result = engine.run(df)

# User triggers execution
result.pass_df.write.format("delta").save("/mnt/silver/customers")
result.quarantine_df.write.format("delta").save("/mnt/quarantine/customers")

# Or single guaranteed-one-scan write
result.write_all("/mnt/output/", format="delta", partition_by_route=True)
```

## Diagnostic / Warning Mode

```python
# Only use for testing — adds _dqx_warnings column, not for production
result = engine.run(df, warnings=True)

# View warnings on passing records
result.warnings_on_pass.show()

# View warnings across all records
result.warnings_on_all.show()
```

## Count-Only Mode (CI gates, monitoring)

```python
from sparkdqx import validation_summary

summary = validation_summary(df, rules, suite_name="customer_dq")
summary.show()
summary.to_json("/out/dq_summary.json")
```

## Pillar Introspection

```python
# Pure Python — no Spark job
engine.suite_pillars()          # which pillars are covered
engine.uncovered_pillars()      # pillars with zero checks

# CI gate — raise if required pillars not covered
engine.assert_pillar_coverage([Pillar.COMPLETENESS, Pillar.VALIDITY])
```

## Metadata Checks (no Spark)

```python
from sparkdqx import ColumnExistenceCheck, DataTypeCheck, run_metadata_checks

checks = [
    ColumnExistenceCheck(columns=["customer_id", "email", "age"]),
    DataTypeCheck(expected_types={"age": "integer", "email": "string"}),
]

results = run_metadata_checks(checks, df)  # no Spark job
for r in results:
    print(r)
```

## YAML Rule Definition

```yaml
suite: customer_onboarding_dq

checks:
  - check_id: is_not_null
    column: customer_id
    severity: ERROR
    params:
      null_equivalents: ["N/A", "NA", "null", ""]

  - check_id: value_between
    column: age
    severity: ERROR
    params:
      min: 0
      max: 130

  - check_id: sql_expression
    expression: "revenue >= 0"
    error_message: "Revenue must be non-negative"
    pillar: VALIDITY
    severity: ERROR
```

## Plugin Extension

```python
from sparkdqx.core.models import BaseCheck
from sparkdqx.core.annotations import dq_pillar
from sparkdqx.core.constants import Pillar
from sparkdqx.plugins import PluginRegistry
import pyspark.sql.functions as F

@dq_pillar(Pillar.VALIDITY)
class MyDomainCheck(BaseCheck):
    @property
    def check_id(self): return "my_domain_check"
    def predicate_expr(self): return F.col(self.column) != "INVALID"
    def error_expr(self): return F.lit(f"Column {self.column} has invalid value")

PluginRegistry.register(MyDomainCheck)
```

## Available Checks

| Category | Check | Pillar |
|----------|-------|--------|
| Primitive | `NotNullCheck` (+ null_equivalents) | COMPLETENESS |
| Primitive | `RangeCheck` | VALIDITY |
| Primitive | `RegexCheck` | CONFORMITY |
| Primitive | `AllowedValuesCheck` | VALIDITY |
| Primitive | `LengthCheck` | VALIDITY |
| Semantic | `EmailCheck`, `URLCheck`, `UUIDCheck`, `PhoneCheck`, `IPv4Check` | CONFORMITY |
| Semantic | `PositiveCheck`, `NonNegativeCheck`, `NotEmptyCheck` | VALIDITY / COMPLETENESS |
| SQL | `SQLExpressionCheck` | VALIDITY (default, overridable) |
| Metadata | `ColumnExistenceCheck`, `DataTypeCheck`, `NullableCheck` | CONFORMITY |
| Dataset | `UniquenessCheck`, `CompletenessCheck`, `RowCountCheck`, `FreshnessCheck` | various |

## Design Specification

Full design spec: [`requirements/DESIGN_SPEC.md`](requirements/DESIGN_SPEC.md)

---

*© ajslab — ajslab-sparkdqx — Predicate-First Data Quality for Apache Spark*
