"""Reusable transformations for the Spotify silver layer."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


class reusable:
    """Helper class used by the silver notebook."""

    def dropColumns(self, df: DataFrame, columns: list) -> DataFrame:
        """Drop the given columns if they exist (for example Auto Loader's _rescued_data)."""
        existing = [c for c in columns if c in df.columns]
        return df.drop(*existing)


def add_duration_flag(df: DataFrame, col_name: str = "duration_sec") -> DataFrame:
    """Label each track as low (< 150s), medium (< 300s) or high."""
    return df.withColumn(
        "durationFlag",
        F.when(F.col(col_name) < 150, "low")
        .when(F.col(col_name) < 300, "medium")
        .otherwise("high"),
    )


def clean_track_name(df: DataFrame) -> DataFrame:
    """Replace hyphens in track names with spaces."""
    return df.withColumn("track_name", F.regexp_replace(F.col("track_name"), "-", " "))


def upper_user_name(df: DataFrame) -> DataFrame:
    return df.withColumn("user_name", F.upper(F.col("user_name")))
