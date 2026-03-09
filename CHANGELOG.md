# Changelog

All notable changes to `ajslab-sparkdqx` will be documented in this file.

## [0.1.0] — 2024

### Added
- Predicate-first evaluation engine with lazy DataFrame outputs
- Binary pass/quarantine split — `pass_df ∪ quarantine_df = source_df`
- Opt-in WARNING mode (`warnings=True`) for diagnostic use only
- Primitive checks: `IsNotNullCheck` (with `null_equivalents`), `RangeCheck`, `RegexCheck`,
  `LengthCheck`, `AllowedValuesCheck`, `ComparisonCheck`
- Semantic checks: `EmailCheck`, `URLCheck`, `UUIDCheck`, `PhoneCheck`, `IPv4Check`,
  `IsPositiveCheck`, `IsNonNegativeCheck`, `IsNotEmptyCheck`, `USPostalCodeCheck`
- `SQLExpressionCheck` — universal Spark SQL escape hatch with configurable pillar
- Metadata checks (no Spark): `ColumnExistenceCheck`, `DataTypeCheck`, `NullableCheck`, `ColumnCountCheck`
- Dataset checks: `UniquenessCheck`, `CompletenessCheck`, `RowCountCheck`, `FreshnessCheck`
- DQ pillar annotation system (`@dq_pillar`) with `Pillar` enum
- Pillar resolution order: annotation → user override → class default → CUSTOM
- `SQLExpressionCheck` default pillar: `VALIDITY`; `RegexCheck` default: `CONFORMITY`
- `RuleLoader` — YAML, JSON, and dict/list input formats
- `RuleBuilder` — fluent Python API
- `RuleValidator` — first-class validation with structural, semantic, and schema checks
- `DQEngine` with suite-level null equivalents and pillar introspection
- `StreamingDQEngine` — foreachBatch Structured Streaming adapter
- `validation_summary()` — count-only execution mode (single Spark `.agg()` Action)
- Plugin registry with `entry_points` auto-discovery and manual registration
- `write_all()` with `partition_by_route=True` for guaranteed single-scan writes
- GitHub Actions CI pipeline
