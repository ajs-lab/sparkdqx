# sparkdqx — Technical Guide

> Publisher: ajslab | Product: ajslab-sparkdqx | Version: 0.1.0

This document explains how the library is structured, how the code flows at
runtime, and how to navigate the codebase. It is intended for contributors,
integrators, and anyone who wants to understand what is happening under the hood.

---

## Package Layout

```
sparkdqx/
├── __init__.py          public API surface — re-exports everything the user needs
├── _config.py           global defaults (default_null_equivalents)
├── core/                shared contracts and enumerations — no Spark dependency
│   ├── constants.py     Pillar enum, Severity enum, ErrorType enum
│   ├── annotations.py   @dq_pillar decorator
│   └── models.py        BaseCheck abstract class, DQResult, ValidationSummary, ValidatorResult
├── checks/              all check implementations, grouped by tier
│   ├── primitives/      atomic building blocks — seven classes
│   ├── semantic/        composed checks that delegate to primitives
│   ├── sql/             SQLExpressionCheck — escape hatch
│   ├── metadata/        schema-level checks, no Spark job
│   └── dataset/         aggregate checks, each triggers a Spark Action
├── engine/              execution orchestration
│   ├── predicate_engine.py  builds Column expressions, routes rows, owns DQResult
│   ├── evaluator.py         DQEngine — public batch entry point
│   ├── streaming.py         StreamingDQEngine — foreachBatch adapter
│   └── summary.py           validation_summary() — count-only mode
├── rules/               rule definition and loading (renamed from io/)
│   ├── registry.py      check_id string → class mapping
│   ├── rule_loader.py   YAML / JSON / dict → List[BaseCheck]
│   ├── rule_builder.py  fluent Python API → List[BaseCheck]
│   └── rule_validator.py    validates rules before engine execution
└── plugins/
    └── registry.py      entry_points auto-discovery, manual registration
```

---

## The Three Entry Points

There are three ways to use the library. Each is a different execution mode.

### 1. Full evaluation — `DQEngine`

The standard path. Returns lazy DataFrames — no Spark job until the user
writes or counts.

```
RuleLoader / RuleBuilder
        │
        ▼
   RuleValidator          ← runs automatically inside DQEngine.__init__
        │
        ▼
    DQEngine.run(df)
        │
        ▼
  PredicateEngine.build()  ← builds Column expressions, no Spark Action
        │
   ┌────┴────┐
pass_df   quarantine_df    ← lazy DataFrames returned to caller
```

### 2. Count-only — `validation_summary()`

Fires exactly one Spark `.agg()` Action. No routing, no error columns.
Used for CI gates and monitoring dashboards.

```
validation_summary(df, rules)
        │
        ▼
  one .agg() Action
        │
        ▼
  ValidationSummary        ← plain Python dataclass, not a DataFrame
```

### 3. Metadata checks — `run_metadata_checks()`

No Spark job at all. Operates on `df.schema` (a Python `StructType`).
Useful for schema contract enforcement before the pipeline starts.

```
run_metadata_checks(checks, df)
        │
        ▼
  each check calls .run(df.schema)   ← pure Python, no Spark
        │
        ▼
  List[MetadataCheckResult]
```

---

## How `DQEngine.run()` Works Internally

Understanding this is the key to understanding the whole library.

**Step 1 — Engine is constructed, not yet run**

`DQEngine.__init__` receives the check list. It immediately runs
`RuleValidator` to catch definition errors, then applies suite-level
`default_null_equivalents` to any `NotNullCheck` that has not set its own.

**Step 2 — `engine.run(df)` is called**

This creates a fresh `PredicateEngine` instance and calls `build(df)`.
No Spark Action happens here.

**Step 3 — Flag columns are attached (`PredicateEngine.build`)**

For each ERROR-severity check, one boolean flag column is added to a staging
DataFrame via `withColumn`. The flag is `True` when the row *fails* the check
(`~check.predicate_expr()`). This is a single `withColumn` chain — one
transformation pass, not multiple scans.

```python
# simplified view of what happens inside build()
for i, check in enumerate(error_checks):
    staged = staged.withColumn(f"__dqx_flag_{i}__", ~check.predicate_expr())
```

**Step 4 — Combined error flag**

All per-check flags are OR-ed into one `__dqx_any_error__` boolean column.

**Step 5 — Split via filter**

Two lazy DataFrames are produced using `.filter()`:
- `pass_staged` — rows where `__dqx_any_error__` is False
- `quarantine_staged` — rows where it is True

Neither filter triggers a Spark job.

**Step 6 — Clean up pass_df**

All internal `__dqx_flag_*__` columns are dropped. The caller gets back clean
source columns with nothing added.

**Step 7 — Build quarantine error column**

`_attach_errors()` builds a `_dqx_errors` struct-array column. For each
check, it uses `F.when(flag_col, F.struct(...))` — so `error_expr()` is
only evaluated for rows where that specific check failed. This is the
predicate-first guarantee.

**Step 8 — Return DQResult**

A `NamedTuple` containing `pass_df`, `quarantine_df`, `run_id`, `suite_name`.
Both DataFrames are still lazy. Spark has not read a single row yet.

---

## The Check Contract (`BaseCheck`)

Every check — primitive, semantic, SQL, dataset — inherits from `BaseCheck`
defined in `core/models.py`. The contract requires exactly two methods:

```python
def predicate_expr(self) -> Column:
    # Returns True for VALID rows.
    # Evaluated for every row in the dataset.
    # Must be a Catalyst-native Column expression. No Python UDFs.

def error_expr(self) -> Column:
    # Returns a string describing the failure.
    # Only evaluated for rows where predicate_expr() returned False.
```

Everything else — pillar resolution, severity, null equivalents, validation —
is handled by the base class or the engine.

---

## Check Tiers and Their Differences

| Tier | Base class | Spark job | Used by engine |
|------|-----------|-----------|----------------|
| Primitives | `BaseCheck` | No (lazy Column) | Yes — row routing |
| Semantic | `BaseCheck` | No (lazy Column) | Yes — row routing |
| SQL | `BaseCheck` | No (lazy Column) | Yes — row routing |
| Metadata | none (duck-typed) | No (schema only) | No — run separately |
| Dataset | none (duck-typed) | Yes (aggregation) | No — run separately |

Metadata and dataset checks are intentionally not subclasses of `BaseCheck`.
They have a different execution model — they cannot be combined into the
single-pass predicate evaluation that row-level checks use. They expose a
`.run(df)` or `.run(schema)` method instead and are executed via
`run_metadata_checks()` and `run_dataset_checks()` helpers.

---

## Semantic Checks — Delegation Pattern

Semantic checks do not duplicate logic. Each delegates its `predicate_expr`
and `error_expr` to a primitive instance held in `self._delegate`.

```
EmailCheck
  └── self._delegate = RegexCheck(column, pattern=EMAIL_PATTERN)
        └── predicate_expr() → col.isNotNull() & col.rlike(pattern)
```

The semantic check overrides `error_expr()` only to provide a
human-readable message (`"not a valid email"` instead of
`"does not match pattern ^[a-z...]"`). Everything else comes from the
primitive.

---

## Pillar Resolution Order

When the engine reads `check.pillars`, it resolves in this order:

```
1. pillar_override set at construction (from YAML pillar: field or builder)
2. @dq_pillar annotation on the class
3. default_pillar class variable
4. Pillar.CUSTOM
```

The resolution logic lives in `BaseCheck.pillars` property in `core/models.py`.
The `@dq_pillar` decorator in `core/annotations.py` sets a `__dq_pillars__`
attribute on the class. `get_pillars()` reads it.

---

## Rule Loading Pipeline

```
YAML file          JSON file         Python dict/list      RuleBuilder
    │                  │                    │                   │
    └──────────────────┴────────────────────┘                   │
                       │                                        │
               RuleLoader.from_*(...)                    .build()
                       │                                        │
               _parse_check() per rule                          │
                       │                                        │
               registry.get(check_id) → class                  │
                       │                                        │
               cls(**kwargs)                                    │
                       └───────────────────────────────────────┘
                                       │
                            List[BaseCheck]
                                       │
                               RuleValidator
                                       │
                                  DQEngine
```

`registry.py` owns the `check_id → class` mapping. `rule_loader.py` owns the
parsing and kwarg construction. They are separated so the registry can be
extended (via `RuleLoader.register_check()` or `PluginRegistry`) without
touching the loading logic.

---

## Warning Mode

By default, `WARNING` checks are completely ignored — their `predicate_expr`
is never called and no Column expression is constructed. This is deliberate:
constructing and evaluating warning expressions on billions of rows in
production with nobody watching them is wasteful.

When `engine.run(df, warnings=True)` is called, `_attach_warnings()` is
invoked inside `PredicateEngine.build()`. It builds a `_dqx_warnings`
struct-array column using the same `F.when(~predicate, struct(...))` pattern
used for errors. Both `pass_df` and `quarantine_df` get this column.

`DQResult` exposes two convenience properties — `warnings_on_pass` and
`warnings_on_all` — which are lazy filters on top of the warning column.
They do not trigger any additional Spark job.

---

## Output Columns

`pass_df` — source columns only, nothing added in production mode.

`quarantine_df` — source columns plus:

| Column | Type | Description |
|--------|------|-------------|
| `_dqx_errors` | `array<struct>` | One entry per failed check |
| `_dqx_run_id` | `string` | UUID for this engine run |
| `_dqx_run_ts` | `timestamp` | UTC time of the run |
| `_dqx_batch_id` | `long` | Micro-batch ID (streaming only) |

Each struct inside `_dqx_errors` has: `check_id`, `column`, `message`,
`pillar`, `severity`.

The struct-array design means the quarantine table schema is stable — adding
a new check does not add a new column to the Delta table.

---

## Plugin System

A plugin is any Python package that:
1. Subclasses `BaseCheck`
2. Declares an entry point under the group `sparkdqx.checks`

```toml
# plugin's pyproject.toml
[project.entry-points."sparkdqx.checks"]
my_check = "myplugin.checks:MyCustomCheck"
```

`PluginRegistry.load()` is called automatically and scans all installed
packages for this entry point group. Failed imports log a warning and
continue — one broken plugin does not crash the pipeline.

For runtime registration without entry points:

```python
PluginRegistry.register(MyCustomCheck)
RuleLoader.register_check("my_check", MyCustomCheck)  # makes it available in YAML/JSON
```

---

## Where to Start Reading the Code

If you want to understand the library in order of importance:

1. `core/constants.py` — `Pillar`, `Severity` enums. Tiny file, sets the vocabulary.
2. `core/models.py` — `BaseCheck` contract. Everything else builds on this.
3. `checks/primitives/null_check.py` — simplest real check, shows the predicate/error pattern.
4. `engine/predicate_engine.py` — the core algorithm. `PredicateEngine.build()` is the heart of the library.
5. `engine/evaluator.py` — `DQEngine`, the public API wrapper around `PredicateEngine`.
6. `rules/rule_loader.py` — how YAML/JSON becomes `List[BaseCheck]`.
7. `rules/rule_validator.py` — how definition errors are caught before Spark runs.

---

## Key Design Invariants

These are the properties the library guarantees and that all code changes must preserve:

- `pass_df.count() + quarantine_df.count() == source_df.count()` — no rows lost
- `engine.run()` triggers zero Spark Actions
- `error_expr()` is never evaluated on rows where `predicate_expr()` returned True
- WARNING Column expressions are never constructed when `warnings=False`
- `pass_df` has no `_dqx_*` columns in production mode
- `_dqx_errors` schema is fixed regardless of how many checks are in the suite

---

*© ajslab — ajslab-sparkdqx*
