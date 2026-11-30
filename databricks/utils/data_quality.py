"""Data quality checks run on the silver tables after each load."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def null_key_count(df: DataFrame, key: str) -> int:
    return df.filter(F.col(key).isNull()).count()


def duplicate_key_count(df: DataFrame, key: str) -> int:
    """Number of key values that appear more than once."""
    return df.groupBy(key).count().filter(F.col("count") > 1).count()


def orphan_count(fact: DataFrame, dim: DataFrame, key: str) -> int:
    """Fact rows whose key has no match in the dimension."""
    return fact.join(dim.select(key).distinct(), on=key, how="left_anti").count()


def run_checks(tables: dict, keys: dict, foreign_keys: list) -> list:
    """Run all checks and return a list of result rows.

    tables: {"DimUser": df, ...}
    keys: {"DimUser": "user_id", ...}
    foreign_keys: [("FactStream", "DimUser", "user_id"), ...]
    """
    results = []
    for name, key in keys.items():
        df = tables[name]
        results.append((name, "row_count", df.count()))
        results.append((name, f"null_{key}", null_key_count(df, key)))
        results.append((name, f"duplicate_{key}", duplicate_key_count(df, key)))
    for fact, dim, key in foreign_keys:
        results.append((fact, f"orphan_{key}_vs_{dim}", orphan_count(tables[fact], tables[dim], key)))
    return results


def failed_checks(results: list) -> list:
    """Every check except row_count should return 0."""
    return [r for r in results if r[1] != "row_count" and r[2] > 0]
