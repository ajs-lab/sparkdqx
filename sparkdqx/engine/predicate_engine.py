"""
sparkdqx.engine.predicate_engine
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Builds all Column expressions for a check suite and assembles the
pass / quarantine DataFrames.  No Spark Actions are triggered here —
all operations are lazy transformations.

Publisher : ajslab
Author    : ajslab
Product   : ajslab-sparkdqx
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import List, NamedTuple, Optional

import pyspark.sql.functions as F
from pyspark.sql import DataFrame
from pyspark.sql.types import ArrayType, StringType, StructField, StructType

from sparkdqx.core.constants import Severity
from sparkdqx.core.models import BaseCheck

# Column names injected into quarantine DataFrame
_COL_ERRORS = "_dqx_errors"
_COL_WARNINGS = "_dqx_warnings"
_COL_RUN_ID = "_dqx_run_id"
_COL_RUN_TS = "_dqx_run_ts"
_COL_ROUTE = "_dqx_route"

_ERROR_STRUCT = StructType([
    StructField("check_id", StringType(), True),
    StructField("column", StringType(), True),
    StructField("message", StringType(), True),
    StructField("pillar", StringType(), True),
    StructField("severity", StringType(), True),
])


class DQResult(NamedTuple):
    """Lazy result returned by ``DQEngine.run()``.

    Both DataFrames are unevaluated — no Spark Action has been triggered.
    The user decides when and how to materialise them.

    Guarantee: ``pass_df ∪ quarantine_df`` covers all rows of the source.
    """

    pass_df: DataFrame
    quarantine_df: DataFrame
    run_id: str
    suite_name: str

    def write_all(
        self,
        base_path: str,
        format: str = "delta",
        mode: str = "append",
        partition_by_route: bool = True,
    ) -> None:
        """Write pass and quarantine in a single partitioned write.

        When ``partition_by_route=True``, unions pass and quarantine rows into one
        DataFrame partitioned by ``_dqx_route``.  This gives Spark's optimizer the
        best opportunity to fuse the two branches into a single source scan, but the
        outcome depends on the chosen storage format and Spark's DAG fusion heuristics.
        For a guaranteed single scan, cache the source DataFrame before calling
        ``DQEngine.run()``.

        Parameters
        ----------
        base_path:
            Root output path. Partitions are written as sub-directories.
        format:
            Spark write format (default ``"delta"``).
        mode:
            Write mode (default ``"append"``).
        partition_by_route:
            When ``True`` (default), writes one DataFrame partitioned by
            ``_dqx_route``. When ``False``, writes pass and quarantine
            separately.
        """
        if partition_by_route:
            combined = self.pass_df.withColumn(_COL_ROUTE, F.lit("pass")).unionByName(
                self.quarantine_df.withColumn(_COL_ROUTE, F.lit("quarantine")),
                allowMissingColumns=True,
            )
            combined.write.format(format).mode(mode).partitionBy(_COL_ROUTE).save(base_path)
        else:
            self.pass_df.write.format(format).mode(mode).save(f"{base_path}/pass")
            self.quarantine_df.write.format(format).mode(mode).save(f"{base_path}/quarantine")

    @property
    def warnings_on_pass(self) -> Optional[DataFrame]:
        """Lazy filter: rows from pass_df that have at least one warning.
        Only available when engine was run with ``warnings=True``.
        """
        if _COL_WARNINGS not in self.pass_df.columns:
            return None
        return self.pass_df.filter(F.size(F.col(_COL_WARNINGS)) > 0)

    @property
    def warnings_on_all(self) -> Optional[DataFrame]:
        """Lazy union: warning rows from both pass_df and quarantine_df.
        Only available when engine was run with ``warnings=True``.
        """
        warn_pass = self.warnings_on_pass
        if warn_pass is None:
            return None
        warn_q = self.quarantine_df.filter(F.size(F.col(_COL_WARNINGS)) > 0) \
            if _COL_WARNINGS in self.quarantine_df.columns else None
        if warn_q is not None:
            return warn_pass.unionByName(warn_q, allowMissingColumns=True)
        return warn_pass


class PredicateEngine:
    """Internal engine that builds Column expressions and routes rows.

    All methods return lazy DataFrames — no Actions triggered.
    """

    def __init__(self, checks: List[BaseCheck], suite_name: str = "default") -> None:
        self._error_checks = [c for c in checks if c.severity == Severity.ERROR]
        self._warning_checks = [c for c in checks if c.severity == Severity.WARNING]
        self.suite_name = suite_name
        self.run_id = str(uuid.uuid4())
        self.run_ts = datetime.now(tz=timezone.utc).replace(tzinfo=None)

    def build(self, df: DataFrame, warnings: bool = False) -> DQResult:
        """Build pass and quarantine DataFrames from the source DataFrame.

        Parameters
        ----------
        df:
            Source DataFrame.
        warnings:
            When ``True``, warning Column expressions are built and appended.
            When ``False`` (default/production mode), warning checks are
            completely skipped — no Column expressions are constructed.

        Returns
        -------
        DQResult
            Named tuple of lazy ``pass_df`` and ``quarantine_df``.
        """
        # --- build error flag -------------------------------------------
        # One combined boolean Column: True when ANY error check fails.
        # Predicate-first: error_expr is never evaluated for passing rows.
        if not self._error_checks:
            # No error checks — all rows pass
            pass_df = df
            quarantine_df = df.limit(0)  # empty schema-consistent DataFrame
            if warnings:
                pass_df = self._attach_warnings(pass_df)
                quarantine_df = self._attach_warnings(quarantine_df)
            return DQResult(
                pass_df=pass_df,
                quarantine_df=quarantine_df,
                run_id=self.run_id,
                suite_name=self.suite_name,
            )

        # Build per-check flag columns on a staging DataFrame.
        # We project: original cols + one boolean flag per error check.
        # This is a single withColumn chain — one transformation pass.
        staged = df
        flag_cols = []
        for i, check in enumerate(self._error_checks):
            flag_col = f"__dqx_flag_{i}__"
            staged = staged.withColumn(flag_col, ~check.predicate_expr())
            flag_cols.append((flag_col, check))

        # Combined error flag
        combined_error = F.lit(False)
        for flag_col, _ in flag_cols:
            combined_error = combined_error | F.col(flag_col)
        staged = staged.withColumn("__dqx_any_error__", combined_error)

        # Split into pass and quarantine using filter — lazy, no Action
        pass_staged = staged.filter(~F.col("__dqx_any_error__"))
        quarantine_staged = staged.filter(F.col("__dqx_any_error__"))

        # Clean pass_df — drop all internal columns
        internal = ["__dqx_any_error__"] + [fc for fc, _ in flag_cols]
        pass_df = pass_staged.drop(*internal)

        # Build quarantine_df with error struct array
        quarantine_df = self._attach_errors(quarantine_staged, flag_cols)
        quarantine_df = quarantine_df.drop(*internal)

        # Attach warning columns if diagnostic mode requested
        if warnings and self._warning_checks:
            pass_df = self._attach_warnings(pass_df)
            quarantine_df = self._attach_warnings(quarantine_df)

        # Attach run metadata to quarantine
        quarantine_df = quarantine_df \
            .withColumn(_COL_RUN_ID, F.lit(self.run_id)) \
            .withColumn(_COL_RUN_TS, F.lit(self.run_ts.isoformat()).cast("timestamp"))

        return DQResult(
            pass_df=pass_df,
            quarantine_df=quarantine_df,
            run_id=self.run_id,
            suite_name=self.suite_name,
        )

    def _attach_errors(self, df: DataFrame, flag_cols: list) -> DataFrame:
        """Append ``_dqx_errors`` struct-array column to the DataFrame."""
        error_structs = []
        for flag_col, check in flag_cols:
            # Only include this check's struct when its flag is True
            struct_expr = F.when(
                F.col(flag_col),
                F.struct(
                    F.lit(check.check_id).alias("check_id"),
                    F.lit(check.column or "").alias("column"),
                    check.error_expr().alias("message"),
                    F.lit(check.pillars[0].value if check.pillars else "Custom").alias("pillar"),
                    F.lit(check.severity.value).alias("severity"),
                ),
            )
            error_structs.append(struct_expr)

        # Build array, filter nulls (checks that passed on this row)
        errors_array = F.array(*error_structs)
        errors_filtered = F.filter(errors_array, lambda x: x.isNotNull())
        return df.withColumn(_COL_ERRORS, errors_filtered)

    def _attach_warnings(self, df: DataFrame) -> DataFrame:
        """Append ``_dqx_warnings`` struct-array column (diagnostic mode)."""
        if not self._warning_checks:
            # Always use the documented struct schema — empty array, never array<string>
            return df.withColumn(_COL_WARNINGS, F.array().cast(ArrayType(_ERROR_STRUCT)))

        warning_structs = []
        for check in self._warning_checks:
            struct_expr = F.when(
                ~check.predicate_expr(),
                F.struct(
                    F.lit(check.check_id).alias("check_id"),
                    F.lit(check.column or "").alias("column"),
                    check.error_expr().alias("message"),
                    F.lit(check.pillars[0].value if check.pillars else "Custom").alias("pillar"),
                    F.lit(check.severity.value).alias("severity"),
                ),
            )
            warning_structs.append(struct_expr)

        warnings_array = F.array(*warning_structs)
        warnings_filtered = F.filter(warnings_array, lambda x: x.isNotNull())
        return df.withColumn(_COL_WARNINGS, warnings_filtered)
