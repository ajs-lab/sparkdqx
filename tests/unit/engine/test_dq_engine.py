"""
tests/unit/engine/test_dq_engine.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Tests for DQEngine, DQResult, and SQLExpressionCheck.

Publisher : ajslab  |  Product : ajslab-sparkdqx
"""

import pytest
from pyspark.sql import Row

from sparkdqx import DQEngine, RuleBuilder
from sparkdqx.checks.primitives import IsNotNullCheck, RangeCheck
from sparkdqx.checks.sql import SQLExpressionCheck
from sparkdqx.core.constants import Pillar, Severity


class TestDQEngine:

    def test_all_pass_no_quarantine(self, clean_df):
        rules = [IsNotNullCheck(column="id"), IsNotNullCheck(column="email")]
        engine = DQEngine(rules, validation_mode="skip")
        result = engine.run(clean_df)
        assert result.pass_df.count() == 3
        assert result.quarantine_df.count() == 0

    def test_some_fail_quarantine(self, customer_df):
        rules = [IsNotNullCheck(column="customer_id")]
        engine = DQEngine(rules, validation_mode="skip")
        result = engine.run(customer_df)
        total = result.pass_df.count() + result.quarantine_df.count()
        assert total == customer_df.count()  # guarantee: no rows lost

    def test_pass_union_quarantine_equals_source(self, customer_df):
        rules = [
            IsNotNullCheck(column="customer_id"),
            RangeCheck(column="age", min_val=0, max_val=130),
        ]
        engine = DQEngine(rules, validation_mode="skip")
        result = engine.run(customer_df)
        total = result.pass_df.count() + result.quarantine_df.count()
        assert total == customer_df.count()

    def test_quarantine_has_dqx_errors_column(self, customer_df):
        rules = [IsNotNullCheck(column="customer_id")]
        engine = DQEngine(rules, validation_mode="skip")
        result = engine.run(customer_df)
        if result.quarantine_df.count() > 0:
            assert "_dqx_errors" in result.quarantine_df.columns

    def test_pass_df_has_no_dqx_columns(self, clean_df):
        rules = [IsNotNullCheck(column="id")]
        engine = DQEngine(rules, validation_mode="skip")
        result = engine.run(clean_df)
        dqx_cols = [c for c in result.pass_df.columns if c.startswith("_dqx_")]
        assert len(dqx_cols) == 0

    def test_warnings_mode_adds_warning_column(self, customer_df):
        rules = [
            IsNotNullCheck(column="customer_id"),
            IsNotNullCheck(column="email", severity=Severity.WARNING),
        ]
        engine = DQEngine(rules, validation_mode="skip")
        result = engine.run(customer_df, warnings=True)
        assert "_dqx_warnings" in result.pass_df.columns
        assert "_dqx_warnings" in result.quarantine_df.columns

    def test_no_warnings_column_in_production_mode(self, customer_df):
        rules = [
            IsNotNullCheck(column="customer_id"),
            IsNotNullCheck(column="email", severity=Severity.WARNING),
        ]
        engine = DQEngine(rules, validation_mode="skip")
        result = engine.run(customer_df, warnings=False)
        assert "_dqx_warnings" not in result.pass_df.columns

    def test_null_equivalents_applied(self, customer_df):
        """N/A should be treated as null when null_equivalents set."""
        rules = [IsNotNullCheck(column="customer_id", null_equivalents=["N/A"])]
        engine = DQEngine(rules, validation_mode="skip")
        result = engine.run(customer_df)
        # customer_id=None AND customer_id="N/A" should both be quarantined
        assert result.quarantine_df.count() >= 2

    def test_suite_pillars(self, clean_df):
        rules = [IsNotNullCheck(column="id"), RangeCheck(column="age", min_val=0, max_val=100)]
        engine = DQEngine(rules, suite_name="test_suite", validation_mode="skip")
        pillars = engine.suite_pillars()
        assert Pillar.COMPLETENESS in pillars
        assert Pillar.VALIDITY in pillars

    def test_uncovered_pillars(self):
        rules = [IsNotNullCheck(column="id")]
        engine = DQEngine(rules, validation_mode="skip")
        uncovered = engine.uncovered_pillars()
        # UNIQUENESS, TIMELINESS, etc. should be uncovered
        assert Pillar.UNIQUENESS in uncovered

    def test_assert_pillar_coverage_passes(self):
        rules = [IsNotNullCheck(column="id"), RangeCheck(column="age", min_val=0, max_val=100)]
        engine = DQEngine(rules, validation_mode="skip")
        engine.assert_pillar_coverage([Pillar.COMPLETENESS, Pillar.VALIDITY])

    def test_assert_pillar_coverage_fails(self):
        rules = [IsNotNullCheck(column="id")]
        engine = DQEngine(rules, validation_mode="skip")
        with pytest.raises(ValueError, match="missing required pillars"):
            engine.assert_pillar_coverage([Pillar.UNIQUENESS])

    def test_run_id_is_unique(self, clean_df):
        rules = [IsNotNullCheck(column="id")]
        engine = DQEngine(rules, validation_mode="skip")
        r1 = engine.run(clean_df)
        r2 = engine.run(clean_df)
        assert r1.run_id != r2.run_id

    def test_default_null_equivalents_applied_suite_wide(self, customer_df):
        rules = [IsNotNullCheck(column="customer_id")]
        engine = DQEngine(
            rules,
            default_null_equivalents=["N/A"],
            validation_mode="skip",
        )
        result = engine.run(customer_df)
        assert result.quarantine_df.count() >= 2


class TestSQLExpressionCheck:

    def test_passes_valid_expression(self, spark):
        df = spark.createDataFrame([Row(revenue=100.0, qty=2, total=200.0)])
        check = SQLExpressionCheck(expression="total = revenue * qty")
        assert df.filter(check.predicate_expr()).count() == 1

    def test_fails_invalid_expression(self, spark):
        df = spark.createDataFrame([Row(revenue=100.0, qty=2, total=999.0)])
        check = SQLExpressionCheck(expression="total = revenue * qty")
        assert df.filter(check.predicate_expr()).count() == 0

    def test_default_pillar_validity(self):
        check = SQLExpressionCheck(expression="a > 0")
        assert Pillar.VALIDITY in check.pillars

    def test_pillar_override(self):
        check = SQLExpressionCheck(expression="a > 0", pillar_override=Pillar.TIMELINESS)
        assert check.pillars == [Pillar.TIMELINESS]

    def test_empty_expression_raises(self):
        with pytest.raises(ValueError, match="non-empty"):
            SQLExpressionCheck(expression="").validate_params()

    def test_error_message_in_error_expr(self, spark):
        df = spark.createDataFrame([Row(x=0)])
        check = SQLExpressionCheck(expression="x > 0", error_message="x must be positive")
        val = df.select(check.error_expr().alias("e")).collect()[0]["e"]
        assert "x must be positive" in val
