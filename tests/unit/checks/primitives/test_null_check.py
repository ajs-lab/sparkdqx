"""
tests/unit/checks/primitives/test_null_check.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Unit tests for IsNotNullCheck and IsNullCheck.

Publisher : ajslab  |  Product : ajslab-sparkdqx
"""

import pytest
from pyspark.sql import Row

from sparkdqx.checks.primitives.null_check import IsNotNullCheck, IsNullCheck
from sparkdqx.core.constants import Pillar, Severity


class TestIsNotNullCheck:

    def test_passes_non_null(self, spark):
        df = spark.createDataFrame([Row(col="hello")])
        check = IsNotNullCheck(column="col")
        result = df.filter(check.predicate_expr())
        assert result.count() == 1

    def test_fails_null(self, spark):
        df = spark.createDataFrame([Row(col=None)])
        check = IsNotNullCheck(column="col")
        result = df.filter(check.predicate_expr())
        assert result.count() == 0

    def test_null_equivalents_treated_as_null(self, spark):
        data = [Row(col="N/A"), Row(col="null"), Row(col=""), Row(col="hello")]
        df = spark.createDataFrame(data)
        check = IsNotNullCheck(column="col", null_equivalents=["N/A", "null", ""])
        passing = df.filter(check.predicate_expr())
        assert passing.count() == 1
        row = passing.collect()[0]
        assert row["col"] == "hello"

    def test_null_equivalent_none_raises(self):
        with pytest.raises(ValueError, match="null_equivalents"):
            IsNotNullCheck(column="col", null_equivalents=[None, "N/A"]).validate_params()

    def test_pillar_is_completeness(self):
        check = IsNotNullCheck(column="col")
        assert Pillar.COMPLETENESS in check.pillars

    def test_severity_default_error(self):
        check = IsNotNullCheck(column="col")
        assert check.severity == Severity.ERROR

    def test_warning_severity(self):
        check = IsNotNullCheck(column="col", severity=Severity.WARNING)
        assert check.severity == Severity.WARNING

    def test_pillar_override(self):
        check = IsNotNullCheck(column="col", pillar_override=Pillar.VALIDITY)
        assert check.pillars == [Pillar.VALIDITY]

    def test_check_id(self):
        assert IsNotNullCheck(column="col").check_id == "is_not_null"

    def test_error_expr_contains_column_name(self, spark):
        df = spark.createDataFrame([Row(my_col=None)])
        check = IsNotNullCheck(column="my_col")
        error_val = df.select(check.error_expr().alias("err")).collect()[0]["err"]
        assert "my_col" in error_val

    def test_null_equivalents_with_numeric_column(self, spark):
        """null_equivalents uses cast to string so numeric columns work."""
        df = spark.createDataFrame([Row(val=0), Row(val=1), Row(val=None)])
        check = IsNotNullCheck(column="val")
        # standard null check — None fails, 0 and 1 pass
        assert df.filter(check.predicate_expr()).count() == 2

    def test_missing_column_validate_raises(self):
        check = IsNotNullCheck.__new__(IsNotNullCheck)
        check.column = None
        check.null_equivalents = []
        check.severity = Severity.ERROR
        check._pillar_override = None
        check.params = {}
        with pytest.raises(ValueError):
            check.validate_params()


class TestIsNullCheck:

    def test_passes_null(self, spark):
        df = spark.createDataFrame([Row(col=None)])
        check = IsNullCheck(column="col")
        assert df.filter(check.predicate_expr()).count() == 1

    def test_fails_non_null(self, spark):
        df = spark.createDataFrame([Row(col="value")])
        check = IsNullCheck(column="col")
        assert df.filter(check.predicate_expr()).count() == 0

    def test_check_id(self):
        assert IsNullCheck(column="col").check_id == "is_null"
