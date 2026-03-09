# ajslab-sparkdqx — Library Design Specification

> **Publisher:** ajslab | **Author:** ajslab | **Product:** ajslab-sparkdqx  
> **Python package:** `sparkdqx` | **PyPI distribution:** `ajslab-sparkdqx`

---

## Table of Contents

1. [Overview](#1-overview)
2. [Core Design Principles](#2-core-design-principles)
3. [Repository and Package Structure](#3-repository-and-package-structure)
4. [Check Architecture](#4-check-architecture)
5. [DQ Pillar Annotation System](#5-dq-pillar-annotation-system)
6. [Rule Input Formats](#6-rule-input-formats)
7. [Rule Validator](#7-rule-validator)
8. [Evaluation Engine](#8-evaluation-engine)
9. [Output Contract](#9-output-contract)
10. [Null Equivalents](#10-null-equivalents)
11. [Plugin and Extension Architecture](#11-plugin-and-extension-architecture)
12. [Reporting and Observability](#12-reporting-and-observability)
13. [Library Inspirations](#13-library-inspirations)
14. [Phased Delivery Plan](#14-phased-delivery-plan)
15. [Package Metadata](#15-package-metadata)

---

## 1. Overview

`sparkdqx` (`ajslab-sparkdqx`) is a production-grade, predicate-first Apache Spark data quality library built and maintained by **ajslab**. It provides a composable framework for validating data at three tiers — metadata, row, and dataset — supporting both batch DataFrames and Structured Streaming pipelines.

The library is lightweight, platform-agnostic, and extensible by design. It draws on patterns from SparkDQ Community, Databricks DQX, Soda Core, Great Expectations, Deequ, Spark Expectations (Nike), and cuallee — while remaining free of external cloud dependencies.

---

## 2. Core Design Principles

### 2.1 Predicate-First Evaluation

Error computation is never performed on the entire dataset. A boolean predicate `Column` expression is evaluated first; only records failing the predicate are passed into error-extraction logic.

Each check defines two expressions:
- `predicate_expr` — a Spark `Column` returning `True` if the record is **valid**
- `error_expr` — a Spark `Column` describing the failure; **only computed when predicate_expr is False**

No Python UDFs are used in the hot path. All expressions are Catalyst-native `Column` operations to preserve predicate pushdown and partition pruning.

### 2.2 Lazy Evaluation — Engine Does Not Trigger Spark Jobs

`engine.run(df)` returns **lazy DataFrames**. No Spark Action is triggered inside the library. The user owns all Actions (writes, counts, caches). This gives Spark's DAG optimiser full visibility over the execution plan.

```python
result = engine.run(df)          # no Spark job — lazy DataFrames returned

# User triggers execution however they choose
result.pass_df.write.format("delta").save("/out/pass")
result.quarantine_df.write.format("delta").save("/out/quarantine")
```

### 2.3 Binary Split — Pass and Quarantine

The engine produces exactly **two** primary output DataFrames:

| Output | Definition |
|--------|-----------|
| `pass_df` | Records failing **zero** ERROR-severity checks. No `_dqx_*` columns appended. |
| `quarantine_df` | Records failing **one or more** ERROR-severity checks. `_dqx_errors` struct-array column appended. |

**Guarantee:** `pass_df ∪ quarantine_df = source_df` (no row dropped, no row duplicated).

### 2.4 Warnings Are Opt-In (Diagnostic Mode Only)

WARNING check computation is **not performed by default**. It is a diagnostic/testing tool, not a production output. Computing warnings on billions of rows with 50+ warning checks is wasteful when no one is inspecting them.

```python
# Default — production mode, zero warning computation
result = engine.run(df)

# Opt-in — diagnostic mode, warning columns added
result = engine.run(df, warnings=True)
```

When `warnings=True`:
- `pass_df` gains a `_dqx_warnings` struct-array column
- `quarantine_df` gains a `_dqx_warnings` struct-array column alongside `_dqx_errors`
- WARNING Column expressions are only constructed in this mode — they are never built in production mode

Warning DataFrames are user-constructed views, not engine outputs:

```python
# Warnings on pass dataset only
warning_df = result.pass_df.filter(F.size(F.col("_dqx_warnings")) > 0)

# Warnings on complete dataset
warning_df = result.pass_df.filter(F.size(F.col("_dqx_warnings")) > 0).union(
    result.quarantine_df.filter(F.size(F.col("_dqx_warnings")) > 0)
)

# Engine convenience properties (lazy, no extra job)
result.warnings_on_pass   # filter on pass_df
result.warnings_on_all    # filter on pass_df ∪ quarantine_df
```

### 2.5 Single-Pass Evaluation

All checks for a suite are applied in one DataFrame transformation pass — one `select` or `withColumn` chain. The engine never triggers multiple Actions during a single suite execution.

### 2.6 DQ Pillar Annotations

Every check class is decorated with `@dq_pillar(...)`. Pillar metadata enables pillar-grouped reporting without changing check implementations.

### 2.7 Metadata Checks Avoid Spark

Metadata checks (schema shape, column existence, data types, nullable flags) operate on `df.schema` — a Python `StructType` — without launching a Spark job.

### 2.8 Count-Only Execution Mode

`validation_summary(df, rules)` runs all ERROR checks in predicate-only aggregate mode. Only counts are collected — no quarantine annotation, no error column projection. One Spark Action (a single `.agg()` call). Suitable for monitoring dashboards and CI gates.

---

## 3. Repository and Package Structure

```
ajslab-sparkdqx/                        # repo root — NOT shipped with library
├── requirements/
│   └── DESIGN_SPEC.md                  # this document
├── sparkdqx/                           # installable Python package
│   ├── __init__.py                     # version, author, public API re-exports
│   ├── core/
│   │   ├── __init__.py
│   │   ├── models.py                   # BaseCheck, DQResult, CheckResult, ValidationSummary
│   │   ├── constants.py                # Pillar enum, Severity enum, ErrorType enum
│   │   └── annotations.py             # @dq_pillar decorator
│   ├── engine/
│   │   ├── __init__.py
│   │   ├── evaluator.py                # DQEngine — batch lazy evaluation
│   │   ├── streaming.py                # StreamingDQEngine — foreachBatch adapter
│   │   ├── predicate_engine.py         # builds Column expressions, routes rows
│   │   └── summary.py                  # validation_summary() count-only mode
│   ├── checks/
│   │   ├── __init__.py
│   │   ├── primitives/                 # atomic building blocks
│   │   │   ├── __init__.py
│   │   │   ├── null_check.py
│   │   │   ├── range_check.py
│   │   │   ├── regex_check.py
│   │   │   ├── comparison_check.py
│   │   │   ├── length_check.py
│   │   │   ├── allowed_values_check.py
│   │   │   └── type_check.py
│   │   ├── semantic/                   # composed from primitives
│   │   │   ├── __init__.py
│   │   │   ├── email_check.py
│   │   │   ├── url_check.py
│   │   │   ├── ip_address_check.py
│   │   │   ├── phone_check.py
│   │   │   ├── uuid_check.py
│   │   │   ├── date_format_check.py
│   │   │   └── postal_code_check.py
│   │   ├── sql/
│   │   │   ├── __init__.py
│   │   │   └── sql_expression_check.py # SQLExpressionCheck — universal escape hatch
│   │   ├── metadata/                   # no Spark job — schema inspection only
│   │   │   ├── __init__.py
│   │   │   ├── column_existence_check.py
│   │   │   ├── schema_check.py
│   │   │   ├── type_check.py
│   │   │   └── nullable_check.py
│   │   └── dataset/                    # aggregate / cross-row checks
│   │       ├── __init__.py
│   │       ├── uniqueness_check.py
│   │       ├── completeness_check.py
│   │       ├── row_count_check.py
│   │       ├── freshness_check.py
│   │       └── stat_check.py
│   ├── rules/
│   │   ├── __init__.py
│   │   ├── yaml_loader.py
│   │   ├── json_loader.py
│   │   ├── rule_builder.py             # fluent Python API
│   │   └── rule_validator.py           # RuleValidator — first-class component
│   ├── plugins/
│   │   ├── __init__.py
│   │   ├── base_plugin.py
│   │   ├── registry.py                 # PluginRegistry — entry_points discovery
│   │   └── loader.py
│   ├── reporting/
│   │   ├── __init__.py
│   │   ├── pillar_reporter.py
│   │   ├── html_reporter.py
│   │   └── json_reporter.py
│   └── utils/
│       ├── __init__.py
│       ├── spark_utils.py
│       ├── schema_utils.py
│       └── logging_utils.py
├── tests/
│   ├── conftest.py                     # shared fixtures, SparkSession
│   ├── fixtures/
│   │   ├── sample_customers.csv
│   │   ├── sample_orders.csv
│   │   └── rules/
│   │       ├── valid_rules.yaml
│   │       ├── invalid_rules.yaml
│   │       └── streaming_rules.yaml
│   └── unit/
│       ├── checks/
│       │   ├── primitives/
│       │   ├── semantic/
│       │   ├── sql/
│       │   ├── metadata/
│       │   └── dataset/
│       ├── engine/
│       └── io/
├── examples/
│   ├── batch_quickstart.py
│   ├── streaming_quickstart.py
│   └── plugin_example/
├── docs/
│   ├── assets/
│   │   └── ajslab-logo.png
│   └── index.md
├── .github/
│   └── workflows/
│       └── ci.yml
├── pyproject.toml
├── setup.cfg
├── MANIFEST.in
├── README.md
├── CHANGELOG.md
└── LICENSE
```

---

## 4. Check Architecture

### 4.1 Check Tiers

| Tier | Location | Spark Job | Scope |
|------|----------|-----------|-------|
| Metadata | `checks/metadata/` | No | `df.schema` — Python only |
| Row | `checks/primitives/` + `checks/semantic/` + `checks/sql/` | Yes (shared single pass) | Per-row Column expression |
| Dataset | `checks/dataset/` | Yes (aggregation) | Full DataFrame or partition |

### 4.2 Two-Tier Check Hierarchy

**Primitives** are atomic building blocks — independent, reusable, fully tested.  
**Semantic checks** are thin composites that delegate to primitives. They carry pre-wired patterns and pillar annotations. No logic duplication.

```
EmailCheck       →  delegates to  RegexCheck(RFC_5322_PATTERN)
PhoneCheck       →  delegates to  RegexCheck(E164_PATTERN)
UUIDCheck        →  delegates to  RegexCheck(UUID_PATTERN)
URLCheck         →  delegates to  RegexCheck(URL_PATTERN)
IsPositiveCheck  →  delegates to  ComparisonCheck(op='>', val=0)
IsNotEmptyCheck  →  delegates to  NullCheck + LengthCheck(min=1)
```

### 4.3 BaseCheck Contract

```python
class BaseCheck(ABC):
    check_id: str                        # unique e.g. 'is_not_null'
    column: Optional[str]                # target column (row checks)
    severity: Severity                   # ERROR | WARNING
    pillars: List[Pillar]                # from @dq_pillar
    params: Dict[str, Any]              # check parameters
    default_pillar: ClassVar[Pillar]    # fallback if no annotation

    @abstractmethod
    def predicate_expr(self) -> Column: ...

    @abstractmethod
    def error_expr(self) -> Column: ...

    def validate_params(self) -> None: ...
```

### 4.4 Full Check Catalogue

#### Primitives

| Check | Pillar | Notes |
|-------|--------|-------|
| `IsNullCheck` / `IsNotNullCheck` | COMPLETENESS | Supports `null_equivalents` array |
| `RangeCheck` | VALIDITY | `min`, `max`, inclusive flags |
| `RegexCheck` | CONFORMITY | Default pillar; user can override |
| `ComparisonCheck` | VALIDITY | `>`, `<`, `>=`, `<=`, `==`, `!=` |
| `LengthCheck` | VALIDITY | `min_length`, `max_length` |
| `AllowedValuesCheck` | VALIDITY | `in_set`, `not_in_set` |
| `TypeCheck` | CONFORMITY | Spark DDL type string |

#### Semantic (composed from primitives)

| Check | Delegates To | Pillar |
|-------|-------------|--------|
| `EmailCheck` | `RegexCheck` | CONFORMITY |
| `URLCheck` | `RegexCheck` | CONFORMITY |
| `IPAddressCheck` | `RegexCheck` | CONFORMITY |
| `PhoneCheck` | `RegexCheck` | CONFORMITY |
| `UUIDCheck` | `RegexCheck` | CONFORMITY |
| `DateFormatCheck` | `RegexCheck` + `TypeCheck` | CONFORMITY |
| `PostalCodeCheck` | `RegexCheck` | CONFORMITY |
| `PositiveCheck` | `ComparisonCheck` | VALIDITY |
| `NegativeCheck` | `ComparisonCheck` | VALIDITY |
| `NonNegativeCheck` | `ComparisonCheck` | VALIDITY |
| `NotEmptyCheck` | `NullCheck` + `LengthCheck` | COMPLETENESS |
| `NotWhitespaceCheck` | `NullCheck` + `RegexCheck` | COMPLETENESS |
| `StartsWithCheck` | `RegexCheck` | CONFORMITY |
| `EndsWithCheck` | `RegexCheck` | CONFORMITY |
| `ContainsCheck` | `SQLExpressionCheck` | VALIDITY |
| `UpperCaseCheck` | `SQLExpressionCheck` | CONFORMITY |
| `LowerCaseCheck` | `SQLExpressionCheck` | CONFORMITY |
| `TrimmedCheck` | `SQLExpressionCheck` | CONFORMITY |

#### SQL / Escape Hatch

| Check | Default Pillar | Notes |
|-------|---------------|-------|
| `SQLExpressionCheck` | VALIDITY | User can override pillar via enum |

#### Metadata (no Spark)

| Check | Pillar |
|-------|--------|
| `ColumnExistenceCheck` | CONFORMITY |
| `SchemaCheck` | CONFORMITY |
| `DataTypeCheck` | CONFORMITY |
| `NullableCheck` | COMPLETENESS |
| `ColumnCountCheck` | CONFORMITY |

#### Dataset (aggregate)

| Check | Pillar |
|-------|--------|
| `UniquenessCheck` | UNIQUENESS |
| `CompletenessCheck` | COMPLETENESS |
| `RowCountCheck` | COMPLETENESS |
| `FreshnessCheck` | TIMELINESS |
| `StatCheck` (mean/stddev/sum/min/max) | ACCURACY |
| `MonotonicCheck` | CONSISTENCY |

---

## 5. DQ Pillar Annotation System

### 5.1 Pillar Enum

```python
class Pillar(str, Enum):
    COMPLETENESS = "Completeness"
    VALIDITY     = "Validity"
    UNIQUENESS   = "Uniqueness"
    CONSISTENCY  = "Consistency"
    TIMELINESS   = "Timeliness"
    CONFORMITY   = "Conformity"
    ACCURACY     = "Accuracy"
    CUSTOM       = "Custom"      # explicit catch-all for unclassified checks
```

### 5.2 Resolution Order

```
1. @dq_pillar annotation on class          built-in checks — always set
2. pillar= field in YAML/JSON/builder      user override — highest priority
3. default_pillar class variable           SQL → VALIDITY, Regex → CONFORMITY
4. Pillar.CUSTOM                           final fallback
```

### 5.3 Usage

```python
@dq_pillar(Pillar.COMPLETENESS)
class IsNotNullCheck(BaseCheck): ...

@dq_pillar(Pillar.VALIDITY, Pillar.CONFORMITY)
class RegexCheck(BaseCheck): ...
```

In YAML — user passes enum string value:
```yaml
- check_id: sql_expression
  expression: "datediff(current_date(), last_login_date) <= 90"
  pillar: TIMELINESS        # maps to Pillar.TIMELINESS enum
  severity: WARNING
```

### 5.4 Suite Pillar Introspection (No Spark)

```python
engine.suite_pillars()          # which pillars are covered by this suite
engine.uncovered_pillars()      # pillars with zero checks defined
engine.checks_by_pillar()       # full breakdown per pillar
engine.assert_pillar_coverage([Pillar.COMPLETENESS, Pillar.VALIDITY])
```

---

## 6. Rule Input Formats

All formats normalise internally to `List[BaseCheck]` before reaching the engine.

| Format | Entry Point | Notes |
|--------|-------------|-------|
| YAML | `RuleLoader.from_yaml(path)` | Recommended; CI-friendly |
| JSON | `RuleLoader.from_json(path)` | Machine-generated configs |
| Python API | `RuleBuilder().add(...).build()` | Type-safe; IDE autocomplete |
| Dict | `RuleLoader.from_dict(d)` | Runtime construction |

### 6.1 YAML Example

```yaml
suite: customer_onboarding_dq

checks:
  - check_id: is_not_null
    column: customer_id
    severity: ERROR

  - check_id: is_not_null
    column: email
    severity: ERROR
    params:
      null_equivalents: ["N/A", "NA", "null", "NULL", "-", "unknown", ""]

  - check_id: value_between
    column: age
    severity: ERROR
    params:
      min: 0
      max: 130

  - check_id: matches_regex
    column: email
    severity: WARNING
    params:
      pattern: '^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$'

  - check_id: sql_expression
    expression: "order_total = unit_price * quantity"
    error_message: "Order total mismatch"
    pillar: VALIDITY
    severity: ERROR

  - check_id: sql_expression
    expression: "datediff(current_date(), last_login_date) <= 90"
    error_message: "Stale record"
    pillar: TIMELINESS
    severity: WARNING
```

### 6.2 Python Fluent API

```python
from sparkdqx.io.rule_builder import RuleBuilder
from sparkdqx.core.constants import Severity, Pillar

rules = (
    RuleBuilder()
    .add_not_null("customer_id")
    .add_not_null("email", null_equivalents=["N/A", "NA", "null", ""])
    .add_range("age", min_val=0, max_val=130)
    .add_regex("email", pattern=r"^[\w.-]+@[\w.-]+\.\w+$", severity=Severity.WARNING)
    .add_sql("order_total = unit_price * quantity",
             error_message="Order total mismatch",
             pillar=Pillar.VALIDITY)
    .add_uniqueness(["customer_id"])
    .build()
)
```

---

## 7. Rule Validator

The `RuleValidator` is a **first-class, independently callable** pipeline stage between rule loading and engine execution.

```
RuleLoader  →  RuleValidator  →  DQEngine
```

### 7.1 Validation Categories

**Structural** (no DataFrame needed):
- `check_id` missing, empty, or not in registry
- `severity` missing or not in `Severity` enum (catches typos like `"CRITCAL"`)
- `pillar` value not in `Pillar` enum (catches typos like `"VALIDTY"`)
- `expression` missing on `SQLExpressionCheck`
- `params` missing required keys for a check type
- `params` containing unrecognised keys
- `column` missing on row-level check
- Duplicate `check_id` values within same suite

**Semantic** (no DataFrame needed):
- `RangeCheck`: `min > max` or `min == max`
- `LengthCheck`: `min_length > max_length`
- `AllowedValuesCheck`: empty set
- `RegexCheck`: invalid regex pattern (Python `re.compile` check)
- `DateFormatCheck`: invalid format string
- `null_equivalents`: contains `None`
- `SQLExpressionCheck`: empty expression string

**Schema** (DataFrame required):
- Column referenced in row check does not exist in schema
- Column referenced in dataset check does not exist
- SQL expression references columns not in schema

**Warnings** (valid but suspicious):
- `SQLExpressionCheck` with no pillar tag (will default to VALIDITY)
- Plugin check with no pillar (will default to CUSTOM)
- Suite has zero checks
- Suite has no ERROR-severity checks
- `null_equivalents` list has >20 values (performance note)

### 7.2 API

```python
from sparkdqx.io.rule_validator import RuleValidator

rules = RuleLoader.from_yaml("rules.yaml")
validator = RuleValidator(rules)

result = validator.validate()           # structural + semantic only
result = validator.validate(df=df)      # + schema validation

result.is_valid          # bool
result.errors            # List[ValidationError]
result.warnings          # List[ValidationWarning]
result.summary()         # prints human-readable report
```

### 7.3 Engine Integration

```python
# strict (default): raises RuleValidationError if any errors
engine = DQEngine(rules)

# warn: logs errors, attempts execution
engine = DQEngine(rules, validation_mode="warn")

# skip: no validation (escape hatch, not recommended)
engine = DQEngine(rules, validation_mode="skip")
```

---

## 8. Evaluation Engine

### 8.1 Batch Engine (`engine/evaluator.py`)

```python
from sparkdqx import DQEngine, RuleLoader

rules = RuleLoader.from_yaml("rules.yaml")
engine = DQEngine(rules)

# No Spark job triggered here
result = engine.run(df)

# User triggers execution
result.pass_df.write.format("delta").save("/out/pass")
result.quarantine_df.write.format("delta").save("/out/quarantine")
```

**`write_all()` — guaranteed single scan via partitioned write:**

```python
# Writes a single partitioned DataFrame — one scan, one job
result.write_all(
    base_path="/out/",
    format="delta",
    partition_by_route=True     # creates _dqx_route=pass / quarantine partitions
)
```

Internally: adds `_dqx_route` column (`"pass"` | `"quarantine"`), writes one DataFrame with `partitionBy("_dqx_route")`. Truly one scan guaranteed — not dependent on Spark DAG fusion heuristics.

### 8.2 Streaming Engine (`engine/streaming.py`)

Uses `foreachBatch`. Batch engine runs inside each micro-batch. Metadata checks execute once per stream start (schema is invariant).

```python
from sparkdqx import StreamingDQEngine, RuleLoader

streaming_engine = StreamingDQEngine(
    rules=RuleLoader.from_yaml("rules.yaml"),
    pass_sink="/mnt/silver/customers",
    quarantine_sink="/mnt/quarantine/customers",
    trigger_interval="30 seconds"
)

query = streaming_engine.start(raw_stream_df)
query.awaitTermination()
```

### 8.3 Count-Only Mode (`engine/summary.py`)

```python
from sparkdqx import validation_summary, RuleLoader

summary = validation_summary(df, RuleLoader.from_yaml("rules.yaml"))
summary.to_json("/out/dq_summary.json")
summary.to_html("/out/dq_report.html")
```

One Spark Action: single `.agg()` call collecting all predicate counts. No quarantine annotation, no error column projection.

### 8.4 Predicate Engine (`engine/predicate_engine.py`)

Internal class. Responsibilities:
- Builds combined `_error_flag` Column (`OR` of all failed ERROR predicates)
- Builds combined `_warning_flag` Column only when `warnings=True`
- Applies single `.select()` projecting flags and error detail columns
- Routes records via `.filter()` into pass and quarantine
- Collects aggregate metrics via Spark Observation API (batch) or accumulator counters (streaming)

---

## 9. Output Contract

### 9.1 Pass DataFrame

All original source columns. **No `_dqx_*` columns** in production mode.  
In diagnostic mode (`warnings=True`): adds `_dqx_warnings` struct-array column.

### 9.2 Quarantine DataFrame

All original source columns plus:

```
_dqx_errors     ArrayType(StructType)   struct fields below
    check_id    StringType
    column      StringType
    message     StringType
    pillar      StringType
    severity    StringType
_dqx_run_id     StringType              UUID for the DQ run
_dqx_run_ts     TimestampType           UTC timestamp
_dqx_batch_id   LongType                micro-batch ID (streaming only)
```

In diagnostic mode (`warnings=True`): also adds `_dqx_warnings` (same struct schema as `_dqx_errors`).

**Why struct-array over multiple columns:**
- Schema is stable — adding a new check does not add a new column to the Delta table
- Queryable without exploding: `_dqx_errors[0].check_id`
- `explode(_dqx_errors)` gives normalised error table for reporting
- Efficient Parquet serialisation

### 9.3 ValidationSummary

Python dataclass — not a DataFrame:

```python
@dataclass
class ValidationSummary:
    run_id:           str
    suite_name:       str
    run_ts:           datetime
    total_rows:       int
    pass_count:       int
    quarantine_count: int
    check_results:    List[CheckResult]
    pillar_coverage:  Dict[Pillar, PillarResult]
```

---

## 10. Null Equivalents

`IsNullCheck` / `IsNotNullCheck` accept a `null_equivalents` parameter — an array of values treated as null:

```python
IsNotNullCheck(
    column="status",
    null_equivalents=["N/A", "NA", "null", "NULL", "-", "unknown", "UNKNOWN", "?", ""]
)
```

**Three-level scope (per-check wins over suite wins over global):**

```python
# Per-check
IsNotNullCheck(column="x", null_equivalents=["N/A"])

# Suite-wide default
DQEngine(rules, default_null_equivalents=["N/A", "NA", "null", ""])

# Global default
sparkdqx.configure(default_null_equivalents=["N/A", "NA", "null", "NULL", ""])
```

**Implementation — single Catalyst expression, no UDF:**

```python
def predicate_expr(self) -> Column:
    base = F.col(self.column).isNotNull()
    if self.null_equivalents:
        return base & ~F.col(self.column).isin(self.null_equivalents)
    return base
```

Spark evaluates `isNotNull()` first and short-circuits — `isin()` only runs for non-null values.

---

## 11. Plugin and Extension Architecture

### 11.1 Plugin Contract

A plugin package must:
1. Depend on `ajslab-sparkdqx`
2. Subclass `BaseCheck` from `sparkdqx.core.models`
3. Register under entry point group `sparkdqx.checks`

```toml
# plugin's pyproject.toml
[project.entry-points."sparkdqx.checks"]
my_check = "myplugin.checks:MyCustomCheck"
```

### 11.2 Manual Registration

```python
from sparkdqx.plugins.registry import PluginRegistry
PluginRegistry.register(MyDomainCheck)
```

### 11.3 Fail-Soft Loading

Plugin `ImportError` or version conflicts log a warning and continue — never crash the host pipeline.

---

## 12. Reporting and Observability

- **Pillar report** — aggregated by DQ dimension from `ValidationSummary.pillar_coverage`
- **HTML report** — inline CSS, browser/email ready
- **JSON report** — machine-readable for monitoring ingestion
- **Delta sink** — summary written to Delta table for historical trending
- **Console** — `summary.show()` tabular output
- **Structured logging** — JSON log events at suite start/end with `run_id`, counts, pillar summaries

---

## 13. Library Inspirations

| Library | Key Inspiration | sparkdqx Distinction |
|---------|----------------|---------------------|
| SparkDQ Community | Check class structure, predicate-first | Adds plugin system, streaming, pillar annotations |
| Databricks DQX | Quarantine pattern, metrics | Platform-agnostic, no WorkspaceClient lock-in |
| Soda Core | YAML-driven rules, CLI | Spark-native, no external cloud dependency |
| Great Expectations | Rich expectation catalogue | Lighter weight, no GE backend |
| Deequ | Constraint suggestion, profiling | No Scala/JVM dependency, pure PySpark |
| Spark Expectations (Nike) | Streaming DQ, Delta quarantine | Adds metadata-tier checks, pillar tagging |
| cuallee | Clean API, multi-framework | Deeper streaming, plugin registry |

---

## 14. Phased Delivery Plan

| Phase | Target | Scope |
|-------|--------|-------|
| 1 — Foundation | Weeks 1–3 | Core engine, row primitives, YAML/JSON loader, pass/quarantine split, basic summary |
| 2 — Coverage | Weeks 4–6 | Dataset checks, metadata checks, Python fluent API, pillar annotations, validator |
| 3 — Streaming | Weeks 7–9 | Structured Streaming, foreachBatch, micro-batch quarantine |
| 4 — Extensibility | Weeks 10–11 | Plugin registry, CLI, HTML/JSON reporting |
| 5 — Hardening | Week 12 | Benchmarks, full test coverage, PyPI packaging, docs site |

---

## 15. Package Metadata

```toml
[project]
name            = "ajslab-sparkdqx"
version         = "0.1.0"
description     = "Predicate-first data quality for Apache Spark"
authors         = [{name = "ajslab", email = "oss@ajslab.io"}]
license         = {text = "Apache-2.0"}
requires-python = ">=3.9"

dependencies = [
    "pyspark>=3.3",
    "pyyaml>=6.0",
    "importlib-metadata>=4.0",
]

[project.optional-dependencies]
dev  = ["pytest", "pytest-cov", "ruff", "mypy", "pre-commit", "pyspark[sql]"]
docs = ["mkdocs", "mkdocs-material"]

[project.entry-points."sparkdqx.checks"]
# built-in checks auto-registered; plugins add entries here
```

The package is **importable as `sparkdqx`** but distributed on PyPI as **`ajslab-sparkdqx`**.  
All module docstrings carry the ajslab publisher/author attribution.

---

*© ajslab — ajslab-sparkdqx — Predicate-First Data Quality for Apache Spark*
