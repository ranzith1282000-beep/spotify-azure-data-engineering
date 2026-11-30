"""Local tests for the silver transformations and data quality checks.

Run with:  pip install pyspark pytest jinja2  then  pytest tests/
"""

import os
import sys

import pytest
from pyspark.sql import SparkSession

sys.path.append(os.path.join(os.path.dirname(__file__), "..", "databricks"))

from utils.transformations import reusable, add_duration_flag, clean_track_name, upper_user_name
from utils.data_quality import run_checks, failed_checks, orphan_count


@pytest.fixture(scope="session")
def spark():
    s = SparkSession.builder.master("local[1]").appName("tests").getOrCreate()
    yield s
    s.stop()


def test_drop_columns_ignores_missing(spark):
    df = spark.createDataFrame([(1, "x")], ["user_id", "_rescued_data"])
    out = reusable().dropColumns(df, ["_rescued_data", "not_there"])
    assert out.columns == ["user_id"]


def test_duration_flag_boundaries(spark):
    df = spark.createDataFrame([(149,), (150,), (299,), (300,)], ["duration_sec"])
    flags = [r.durationFlag for r in add_duration_flag(df).collect()]
    assert flags == ["low", "medium", "medium", "high"]


def test_track_name_and_user_name(spark):
    tracks = spark.createDataFrame([("Night-Drive",)], ["track_name"])
    users = spark.createDataFrame([("Ana Coleman",)], ["user_name"])
    assert clean_track_name(tracks).first().track_name == "Night Drive"
    assert upper_user_name(users).first().user_name == "ANA COLEMAN"


def test_data_quality_catches_problems(spark):
    users = spark.createDataFrame([(1,), (1,), (None,)], "user_id int")
    facts = spark.createDataFrame([(10, 1), (11, 99)], "stream_id int, user_id int")
    results = run_checks(
        {"DimUser": users, "FactStream": facts},
        {"DimUser": "user_id", "FactStream": "stream_id"},
        [("FactStream", "DimUser", "user_id")],
    )
    failed = {(t, c) for t, c, _ in failed_checks(results)}
    assert ("DimUser", "null_user_id") in failed
    assert ("DimUser", "duplicate_user_id") in failed
    assert ("FactStream", "orphan_user_id_vs_DimUser") in failed


def test_clean_data_passes(spark):
    users = spark.createDataFrame([(1,), (2,)], "user_id int")
    facts = spark.createDataFrame([(10, 1), (11, 2)], "stream_id int, user_id int")
    assert orphan_count(facts, users, "user_id") == 0
