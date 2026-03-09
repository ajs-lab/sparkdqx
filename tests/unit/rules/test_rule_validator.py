"""
tests/unit/io/test_rule_validator.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Tests for RuleValidator, RuleLoader, and RuleBuilder.

Publisher : ajslab  |  Product : ajslab-sparkdqx
"""

import json
import os
import tempfile

import pytest

from sparkdqx.checks.primitives import IsNotNullCheck, RangeCheck, RegexCheck
from sparkdqx.checks.sql import SQLExpressionCheck
from sparkdqx.core.constants import Pillar, Severity
from sparkdqx.rules import RuleBuilder, RuleLoader
from sparkdqx.rules.rule_validator import RuleValidator


class TestRuleValidator:

    def test_valid_rules_pass(self):
        rules = [IsNotNullCheck(column="id"), RangeCheck(column="age", min_val=0, max_val=100)]
        result = RuleValidator(rules).validate()
        assert result.is_valid
        assert len(result.errors) == 0

    def test_range_min_gt_max_fails(self):
        rules = [RangeCheck.__new__(RangeCheck)]
        rules[0].column = "age"
        rules[0].severity = Severity.ERROR
        rules[0]._pillar_override = None
        rules[0].params = {}
        rules[0].min_val = 130
        rules[0].max_val = 0
        rules[0].inclusive_min = True
        rules[0].inclusive_max = True
        result = RuleValidator(rules).validate()
        assert not result.is_valid
        assert any("min_val" in e.message for e in result.errors)

    def test_sql_no_pillar_generates_warning(self):
        rules = [SQLExpressionCheck(expression="a > 0")]
        result = RuleValidator(rules).validate()
        assert result.is_valid  # warning, not error
        assert any("pillar" in w.message.lower() for w in result.warnings)

    def test_sql_with_pillar_no_warning(self):
        rules = [SQLExpressionCheck(expression="a > 0", pillar_override=Pillar.VALIDITY)]
        result = RuleValidator(rules).validate()
        pillar_warnings = [w for w in result.warnings if "pillar" in w.message.lower() and "CUSTOM" not in w.message]
        assert len(pillar_warnings) == 0

    def test_empty_suite_generates_warning(self):
        result = RuleValidator([]).validate()
        assert any("zero checks" in w.message for w in result.warnings)

    def test_duplicate_check_generates_warning(self):
        rules = [
            IsNotNullCheck(column="id"),
            IsNotNullCheck(column="id"),
        ]
        result = RuleValidator(rules).validate()
        assert any("duplicate" in w.message.lower() for w in result.warnings)

    def test_schema_check_missing_column(self, spark, customer_df):
        rules = [IsNotNullCheck(column="nonexistent_column")]
        result = RuleValidator(rules).validate(df=customer_df)
        assert not result.is_valid
        assert any("does not exist" in e.message for e in result.errors)

    def test_schema_check_existing_column(self, customer_df):
        rules = [IsNotNullCheck(column="customer_id")]
        result = RuleValidator(rules).validate(df=customer_df)
        schema_errors = [e for e in result.errors if "does not exist" in e.message]
        assert len(schema_errors) == 0

    def test_summary_prints(self, capsys):
        rules = [IsNotNullCheck(column="id")]
        result = RuleValidator(rules).validate()
        result.summary()
        captured = capsys.readouterr()
        assert "sparkdqx" in captured.out.lower() or "ajslab" in captured.out.lower()


class TestRuleLoader:

    def test_from_dict_list(self):
        rules_dict = [
            {"check_id": "is_not_null", "column": "id", "severity": "ERROR"},
            {"check_id": "value_between", "column": "age", "severity": "ERROR",
             "params": {"min": 0, "max": 130}},
        ]
        rules = RuleLoader.from_dict(rules_dict)
        assert len(rules) == 2
        assert rules[0].column == "id"
        assert rules[1].min_val == 0
        assert rules[1].max_val == 130

    def test_from_dict_with_suite_key(self):
        data = {
            "suite": "test_suite",
            "checks": [{"check_id": "is_not_null", "column": "x", "severity": "ERROR"}],
        }
        rules = RuleLoader.from_dict(data)
        assert len(rules) == 1

    def test_from_yaml_file(self):
        yaml_content = """
suite: test
checks:
  - check_id: is_not_null
    column: customer_id
    severity: ERROR
  - check_id: value_between
    column: age
    severity: ERROR
    params:
      min: 0
      max: 130
"""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
            f.write(yaml_content)
            path = f.name
        try:
            rules = RuleLoader.from_yaml(path)
            assert len(rules) == 2
        finally:
            os.unlink(path)

    def test_from_json_file(self):
        data = {
            "checks": [
                {"check_id": "is_not_null", "column": "id", "severity": "ERROR"},
            ]
        }
        with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as f:
            json.dump(data, f)
            path = f.name
        try:
            rules = RuleLoader.from_json(path)
            assert len(rules) == 1
        finally:
            os.unlink(path)

    def test_unknown_check_id_raises(self):
        with pytest.raises(ValueError, match="Unknown check_id"):
            RuleLoader.from_dict([{"check_id": "does_not_exist", "column": "x"}])

    def test_pillar_override_from_dict(self):
        rules = RuleLoader.from_dict([{
            "check_id": "sql_expression",
            "expression": "a > 0",
            "pillar": "TIMELINESS",
            "severity": "WARNING",
        }])
        assert rules[0]._pillar_override == Pillar.TIMELINESS

    def test_invalid_pillar_string_raises(self):
        with pytest.raises(ValueError, match="Unknown pillar"):
            RuleLoader.from_dict([{
                "check_id": "is_not_null",
                "column": "x",
                "pillar": "VALIDTY",  # typo
            }])

    def test_invalid_severity_string_raises(self):
        with pytest.raises(ValueError, match="Unknown severity"):
            RuleLoader.from_dict([{
                "check_id": "is_not_null",
                "column": "x",
                "severity": "CRITCAL",  # typo
            }])


class TestRuleBuilder:

    def test_basic_build(self):
        rules = (
            RuleBuilder()
            .add_not_null("id")
            .add_range("age", min_val=0, max_val=100)
            .build()
        )
        assert len(rules) == 2

    def test_add_email(self):
        from sparkdqx.checks.semantic.email_check import EmailCheck
        rules = RuleBuilder().add_email("email").build()
        assert isinstance(rules[0], EmailCheck)

    def test_add_sql(self):
        rules = RuleBuilder().add_sql("a > 0", pillar=Pillar.VALIDITY).build()
        assert isinstance(rules[0], SQLExpressionCheck)
        assert rules[0]._pillar_override == Pillar.VALIDITY

    def test_add_in_set(self):
        from sparkdqx.checks.primitives.allowed_values_check import AllowedValuesCheck
        rules = RuleBuilder().add_in_set("region", ["EMEA", "APAC"]).build()
        assert isinstance(rules[0], AllowedValuesCheck)

    def test_chaining_returns_builder(self):
        builder = RuleBuilder()
        result = builder.add_not_null("id")
        assert result is builder
