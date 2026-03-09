"""
tests/unit/checks/primitives/test_other_primitives.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Tests for RangeCheck, RegexCheck, LengthCheck, AllowedValuesCheck.

Publisher : ajslab  |  Product : ajslab-sparkdqx
"""

import pytest
from pyspark.sql import Row

from sparkdqx.checks.primitives.range_check import RangeCheck
from sparkdqx.checks.primitives.regex_check import RegexCheck
from sparkdqx.checks.primitives.length_check import LengthCheck
from sparkdqx.checks.primitives.allowed_values_check import AllowedValuesCheck
from sparkdqx.core.constants import Pillar, Severity


class TestRangeCheck:

    def test_passes_in_range(self, spark):
        df = spark.createDataFrame([Row(age=25)])
        check = RangeCheck(column="age", min_val=0, max_val=130)
        assert df.filter(check.predicate_expr()).count() == 1

    def test_fails_below_min(self, spark):
        df = spark.createDataFrame([Row(age=-1)])
        check = RangeCheck(column="age", min_val=0, max_val=130)
        assert df.filter(check.predicate_expr()).count() == 0

    def test_fails_above_max(self, spark):
        df = spark.createDataFrame([Row(age=200)])
        check = RangeCheck(column="age", min_val=0, max_val=130)
        assert df.filter(check.predicate_expr()).count() == 0

    def test_boundary_inclusive_by_default(self, spark):
        df = spark.createDataFrame([Row(age=0), Row(age=130)])
        check = RangeCheck(column="age", min_val=0, max_val=130)
        assert df.filter(check.predicate_expr()).count() == 2

    def test_exclusive_boundary(self, spark):
        df = spark.createDataFrame([Row(age=0)])
        check = RangeCheck(column="age", min_val=0, max_val=130, inclusive_min=False)
        assert df.filter(check.predicate_expr()).count() == 0

    def test_min_greater_than_max_raises(self):
        with pytest.raises(ValueError, match="min_val"):
            RangeCheck(column="age", min_val=130, max_val=0).validate_params()

    def test_min_equals_max_raises(self):
        with pytest.raises(ValueError, match="min_val == max_val"):
            RangeCheck(column="age", min_val=5, max_val=5).validate_params()

    def test_pillar_validity(self):
        check = RangeCheck(column="age", min_val=0, max_val=100)
        assert Pillar.VALIDITY in check.pillars

    def test_no_lower_bound(self, spark):
        df = spark.createDataFrame([Row(val=-999)])
        check = RangeCheck(column="val", max_val=0)
        assert df.filter(check.predicate_expr()).count() == 1

    def test_no_upper_bound(self, spark):
        df = spark.createDataFrame([Row(val=999999)])
        check = RangeCheck(column="val", min_val=0)
        assert df.filter(check.predicate_expr()).count() == 1


class TestRegexCheck:

    def test_passes_matching_pattern(self, spark):
        df = spark.createDataFrame([Row(email="user@test.com")])
        check = RegexCheck(column="email", pattern=r"^[\w.-]+@[\w.-]+\.\w+$")
        assert df.filter(check.predicate_expr()).count() == 1

    def test_fails_non_matching(self, spark):
        df = spark.createDataFrame([Row(email="not-an-email")])
        check = RegexCheck(column="email", pattern=r"^[\w.-]+@[\w.-]+\.\w+$")
        assert df.filter(check.predicate_expr()).count() == 0

    def test_null_fails(self, spark):
        df = spark.createDataFrame([Row(email=None)])
        check = RegexCheck(column="email", pattern=r"^.+$")
        assert df.filter(check.predicate_expr()).count() == 0

    def test_negate_mode(self, spark):
        df = spark.createDataFrame([Row(val="test123"), Row(val="admin")])
        check = RegexCheck(column="val", pattern=r"^admin$", negate=True)
        assert df.filter(check.predicate_expr()).count() == 1

    def test_invalid_pattern_raises(self):
        with pytest.raises(ValueError, match="invalid regex"):
            RegexCheck(column="col", pattern="[invalid(").validate_params()

    def test_empty_pattern_raises(self):
        with pytest.raises(ValueError, match="non-empty"):
            RegexCheck(column="col", pattern="").validate_params()

    def test_default_pillar_conformity(self):
        check = RegexCheck(column="col", pattern=r"\d+")
        assert Pillar.CONFORMITY in check.pillars


class TestLengthCheck:

    def test_passes_within_range(self, spark):
        df = spark.createDataFrame([Row(name="Alice")])
        check = LengthCheck(column="name", min_length=2, max_length=50)
        assert df.filter(check.predicate_expr()).count() == 1

    def test_fails_too_short(self, spark):
        df = spark.createDataFrame([Row(name="A")])
        check = LengthCheck(column="name", min_length=2)
        assert df.filter(check.predicate_expr()).count() == 0

    def test_fails_too_long(self, spark):
        df = spark.createDataFrame([Row(name="A" * 100)])
        check = LengthCheck(column="name", max_length=50)
        assert df.filter(check.predicate_expr()).count() == 0

    def test_null_fails(self, spark):
        df = spark.createDataFrame([Row(name=None)])
        check = LengthCheck(column="name", min_length=1)
        assert df.filter(check.predicate_expr()).count() == 0

    def test_min_greater_than_max_raises(self):
        with pytest.raises(ValueError):
            LengthCheck(column="name", min_length=10, max_length=5).validate_params()


class TestAllowedValuesCheck:

    def test_passes_in_set(self, spark):
        df = spark.createDataFrame([Row(region="EMEA")])
        check = AllowedValuesCheck(column="region", allowed_values=["EMEA", "APAC", "NA"])
        assert df.filter(check.predicate_expr()).count() == 1

    def test_fails_not_in_set(self, spark):
        df = spark.createDataFrame([Row(region="LATAM")])
        check = AllowedValuesCheck(column="region", allowed_values=["EMEA", "APAC", "NA"])
        assert df.filter(check.predicate_expr()).count() == 0

    def test_negate_mode(self, spark):
        df = spark.createDataFrame([Row(status="deleted")])
        check = AllowedValuesCheck(
            column="status", allowed_values=["deleted", "archived"], negate=True
        )
        assert df.filter(check.predicate_expr()).count() == 0

    def test_empty_set_raises(self):
        with pytest.raises(ValueError, match="must not be empty"):
            AllowedValuesCheck(column="col", allowed_values=[]).validate_params()

    def test_check_id_in_set(self):
        assert AllowedValuesCheck(column="c", allowed_values=["a"]).check_id == "in_set"

    def test_check_id_not_in_set(self):
        assert AllowedValuesCheck(column="c", allowed_values=["a"], negate=True).check_id == "not_in_set"
