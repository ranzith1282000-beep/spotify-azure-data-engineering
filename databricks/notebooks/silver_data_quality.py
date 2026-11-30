# Databricks notebook source
# MAGIC %md
# MAGIC # Silver data quality checks
# MAGIC Runs after `silver_dimensions`. Checks each silver table for null keys and duplicate keys,
# MAGIC and checks that every FactStream row has a matching user and track.
# MAGIC The notebook fails if any check fails, so the job stops before the gold layer runs.

# COMMAND ----------

import os
import sys

sys.path.append(os.path.join(os.getcwd(), ".."))

from utils.data_quality import run_checks, failed_checks

# COMMAND ----------

dbutils.widgets.text("catalog", "spotify_cata")
catalog = dbutils.widgets.get("catalog")

keys = {
    "DimUser": "user_id",
    "DimArtist": "artist_id",
    "DimTrack": "track_id",
    "DimDate": "date_key",
    "FactStream": "stream_id",
}
tables = {name: spark.table(f"{catalog}.silver.{name}") for name in keys}

foreign_keys = [
    ("FactStream", "DimUser", "user_id"),
    ("FactStream", "DimTrack", "track_id"),
    ("FactStream", "DimDate", "date_key"),
]

# COMMAND ----------

results = run_checks(tables, keys, foreign_keys)
display(spark.createDataFrame(results, ["table", "check", "value"]))

# COMMAND ----------

failures = failed_checks(results)
if failures:
    raise ValueError(f"Data quality checks failed: {failures}")
print("All data quality checks passed")
