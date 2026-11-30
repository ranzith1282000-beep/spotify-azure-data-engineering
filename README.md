# Spotify data pipeline on Azure

An end-to-end batch pipeline that moves Spotify-style streaming data from an Azure SQL Database into a Databricks lakehouse. Azure Data Factory handles incremental extraction, and Databricks cleans the data into Delta tables in Unity Catalog using the medallion layout (bronze, silver, gold).

The data is synthetic: 500 users, 500 artists, 500 tracks, a 365-day date dimension and 1,000 listening events, plus an incremental batch of changed and new rows.

## Architecture

```
Azure SQL Database (source, star schema)
        |
        |  Azure Data Factory: ForEach over loop_input.json,
        |  incremental copy using a CDC watermark per table (cdc.json)
        v
ADLS Gen2  bronze container (parquet)
        |
        |  Databricks Auto Loader (availableNow trigger)
        v
ADLS Gen2  silver container  ->  Unity Catalog: spotify_cata.silver.*
        |
        |  Data quality checks (job stops if any fail)
        v
Gold layer (Delta Live Tables)
```

The gold layer's Delta Live Tables code isn't in this repo yet. I'll add it next.

## What's in the repo

| Folder | Contents |
|---|---|
| `sql/` | `01_initial_load.sql` creates the five source tables and loads the first batch. `02_incremental_load.sql` adds changed dimension rows and 300 new streams. |
| `adf/` | `loop_input.json` lists each table and its CDC column for the ADF ForEach loop. `cdc.json` holds the starting watermark. `empty.json` is used to reset it. |
| `databricks/notebooks/` | `silver_dimensions.py` (bronze to silver with Auto Loader), `silver_data_quality.py` (checks), `jinja_query_builder.py` (builds join SQL from parameters). |
| `databricks/utils/` | Shared transformation and data quality functions used by the notebooks. |
| `tests/` | PySpark unit tests that run locally without Azure. |

## How the incremental load works

`loop_input.json` lists each source table with the column that tells you when a row last changed (`updated_at`, or `stream_timestamp` for the fact table). For each table, ADF reads the last watermark, copies only rows newer than it into the bronze container as parquet, then writes the new maximum back so the next run starts from there.

In Databricks, Auto Loader keeps a checkpoint of the files it has already processed, so each run of `silver_dimensions` only reads new parquet files. It uses the `availableNow` trigger: it processes everything waiting and then stops, which suits a scheduled job.

## Silver layer transformations

- DimUser: user names upper-cased, duplicates on `user_id` removed
- DimArtist: duplicates on `artist_id` removed
- DimTrack: `durationFlag` added (low under 150 seconds, medium under 300, high otherwise) and hyphens removed from track names
- All tables: Auto Loader's `_rescued_data` column dropped

## Data quality checks

`silver_data_quality.py` runs after the silver load. For every table it counts null keys and duplicate keys. For FactStream it checks that every `user_id`, `track_id` and `date_key` exists in its dimension. If any check returns a non-zero count, the notebook raises an error, which stops the Databricks job before the gold layer runs.

## Changes I made to the tutorial version

- The incremental SQL script reused the same primary keys as the initial load, so every insert failed on the primary key constraint. Its timestamps were also older than the initial load's, so the CDC watermark would have skipped them. I rewrote it so changed dimension rows replace the old row, new streams start at `stream_id` 1001, and timestamps are set with `GETDATE()`. I tested both scripts together locally: all 1,300 streams load with no orphan keys.
- Moved the storage account and catalogue names into notebook widgets instead of hardcoding them in every path.
- Replaced the repeated read and write cells with two functions, `read_bronze` and `write_silver`.
- Switched the trigger from `once=True` (deprecated) to `availableNow=True`, and fixed the `schemaEvolutionMode` option name, which needs the `cloudFiles.` prefix.
- Moved the transformations into `utils/transformations.py` so they can be unit tested.
- Added the data quality notebook and the local test suite.
- Exported the notebooks as `.py` source files instead of a `.dbc` archive, so they can be read on GitHub.

## Running it

1. Create an Azure SQL Database and run `sql/01_initial_load.sql`.
2. Create an ADLS Gen2 account with `bronze`, `silver` and `gold` containers, and a Databricks workspace with Unity Catalog and an external location for the storage account.
3. Build the ADF pipeline using `adf/loop_input.json` and `adf/cdc.json`, and run it.
4. In Databricks, set the `storage_account` and `catalog` widgets, then run `silver_dimensions` followed by `silver_data_quality`.
5. Run `sql/02_incremental_load.sql`, rerun the pipeline, and check that only the new and changed rows come through.

To run the unit tests locally (needs Java):

```
pip install -r requirements.txt
pytest tests/
```

## Tech used

Azure SQL Database, Azure Data Factory, ADLS Gen2, Azure Databricks, Unity Catalog, PySpark, Auto Loader, Delta Lake, Delta Live Tables, Jinja2, pytest

## Credit

I built this project by following Ansh Lamba's YouTube tutorial, [Spotify End-To-End Azure Data Engineering Project (From Beginner To Pro)](https://www.youtube.com/watch?v=vJM0wDrTRxI), then made the changes listed above.
