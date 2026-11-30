# Databricks notebook source
# MAGIC %md
# MAGIC # Silver layer: Spotify dimensions and fact
# MAGIC Reads the parquet files that ADF lands in the bronze container with Auto Loader,
# MAGIC cleans them and writes Delta tables to the silver schema in Unity Catalog.

# COMMAND ----------

# MAGIC %load_ext autoreload
# MAGIC %autoreload 2

# COMMAND ----------

import os
import sys

sys.path.append(os.path.join(os.getcwd(), ".."))

from utils.transformations import reusable, add_duration_flag, clean_track_name, upper_user_name

# COMMAND ----------

# Settings. Change the storage account and catalogue to match your own Azure set-up.
dbutils.widgets.text("storage_account", "<your-storage-account>")
dbutils.widgets.text("catalog", "spotify_cata")

storage_account = dbutils.widgets.get("storage_account")
catalog = dbutils.widgets.get("catalog")

bronze = f"abfss://bronze@{storage_account}.dfs.core.windows.net"
silver = f"abfss://silver@{storage_account}.dfs.core.windows.net"

# COMMAND ----------


def read_bronze(table: str):
    """Incrementally read new parquet files for one table with Auto Loader."""
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.schemaLocation", f"{silver}/{table}/checkpoint")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(f"{bronze}/{table}")
    )


def write_silver(df, table: str):
    """Write the stream to a Delta table once, then stop (batch-style trigger)."""
    (
        df.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{silver}/{table}/checkpoint")
        .trigger(availableNow=True)
        .option("path", f"{silver}/{table}/data")
        .toTable(f"{catalog}.silver.{table}")
        .awaitTermination()
    )


# COMMAND ----------

# MAGIC %md
# MAGIC ## DimUser

# COMMAND ----------

df_user = read_bronze("DimUser")
df_user = upper_user_name(df_user)
df_user = reusable().dropColumns(df_user, ["_rescued_data"])
df_user = df_user.dropDuplicates(["user_id"])
write_silver(df_user, "DimUser")

# COMMAND ----------

# MAGIC %md
# MAGIC ## DimArtist

# COMMAND ----------

df_art = read_bronze("DimArtist")
df_art = reusable().dropColumns(df_art, ["_rescued_data"])
df_art = df_art.dropDuplicates(["artist_id"])
write_silver(df_art, "DimArtist")

# COMMAND ----------

# MAGIC %md
# MAGIC ## DimTrack

# COMMAND ----------

df_track = read_bronze("DimTrack")
df_track = add_duration_flag(df_track)
df_track = clean_track_name(df_track)
df_track = reusable().dropColumns(df_track, ["_rescued_data"])
write_silver(df_track, "DimTrack")

# COMMAND ----------

# MAGIC %md
# MAGIC ## DimDate

# COMMAND ----------

df_date = read_bronze("DimDate")
df_date = reusable().dropColumns(df_date, ["_rescued_data"])
write_silver(df_date, "DimDate")

# COMMAND ----------

# MAGIC %md
# MAGIC ## FactStream

# COMMAND ----------

df_fact = read_bronze("FactStream")
df_fact = reusable().dropColumns(df_fact, ["_rescued_data"])
write_silver(df_fact, "FactStream")
