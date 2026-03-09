"""
tests/conftest.py
~~~~~~~~~~~~~~~~~
Shared pytest fixtures for sparkdqx unit tests.

Publisher : ajslab  |  Product : ajslab-sparkdqx
"""

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import Row
import pyspark.sql.functions as F


@pytest.fixture(scope="session")
def spark():
    """Shared SparkSession for all tests. Local mode, minimal config."""
    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("sparkdqx-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.legacy.allowNegativeScaleOfDecimal", "true")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def customer_df(spark):
    """Sample customer DataFrame with clean and dirty records."""
    data = [
        Row(customer_id="C001", name="Alice",   email="alice@example.com",  age=30, region="EMEA", revenue=100.0),
        Row(customer_id="C002", name="Bob",     email="bob@example.com",    age=25, region="APAC", revenue=200.0),
        Row(customer_id="C003", name="Carol",   email="not-an-email",       age=35, region="NA",   revenue=150.0),
        Row(customer_id=None,   name="Dave",    email="dave@example.com",   age=28, region="EMEA", revenue=50.0),
        Row(customer_id="C005", name="Eve",     email=None,                 age=-1, region="NA",   revenue=-10.0),
        Row(customer_id="N/A",  name="Frank",   email="frank@example.com",  age=45, region="APAC", revenue=300.0),
        Row(customer_id="C007", name="Grace",   email="grace@example.com",  age=22, region="EMEA", revenue=0.0),
    ]
    return spark.createDataFrame(data)


@pytest.fixture
def clean_df(spark):
    """Fully clean DataFrame — all checks should pass."""
    data = [
        Row(id="A001", email="a@test.com", age=25, status="active"),
        Row(id="A002", email="b@test.com", age=30, status="active"),
        Row(id="A003", email="c@test.com", age=35, status="inactive"),
    ]
    return spark.createDataFrame(data)
