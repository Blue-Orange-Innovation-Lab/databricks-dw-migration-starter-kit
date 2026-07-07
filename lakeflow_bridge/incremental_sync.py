# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # Lakeflow Incremental Sync — Migration Bridge (Component 5)
# MAGIC
# MAGIC **Databricks DW Migration Starter Kit** | Blue Orange Digital
# MAGIC
# MAGIC DLT (Lakeflow) pipeline templates for incremental data sync during
# MAGIC migration cutover.  Supports CDC-based streaming and watermark-based
# MAGIC incremental pulls.  See Acc #10 for Lakeflow Connect patterns.
# MAGIC
# MAGIC | Mode | Description |
# MAGIC |------|-------------|
# MAGIC | **cdc** | Applies change records (I/U/D) via `APPLY CHANGES INTO` |
# MAGIC | **watermark** | Pulls rows where watermark column exceeds last sync |

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Configuration

# COMMAND ----------

dbutils.widgets.dropdown("source_type", "teradata", ["teradata", "snowflake", "oracle"], "Source System")
dbutils.widgets.text("source_table", "", "Source Table (fully qualified)")
dbutils.widgets.text("target_catalog", "migration_catalog", "Target UC Catalog")
dbutils.widgets.text("target_schema", "bronze", "Target UC Schema")
dbutils.widgets.dropdown("sync_mode", "watermark", ["cdc", "watermark"], "Sync Mode")
dbutils.widgets.text("watermark_column", "modified_at", "Watermark Column")
dbutils.widgets.text("cdc_change_table", "", "CDC Change Table")
dbutils.widgets.text("jdbc_url", "", "Source JDBC URL")
dbutils.widgets.text("jdbc_user", "", "Source JDBC User")
dbutils.widgets.text("jdbc_password_secret", "", "Secret Scope/Key (scope/key)")
dbutils.widgets.text("primary_keys", "id", "Primary Key Columns (comma-separated)")
dbutils.widgets.text("sequence_by", "modified_at", "Sequence-By Column (CDC ordering)")

source_type = dbutils.widgets.get("source_type")
source_table = dbutils.widgets.get("source_table")
target_catalog = dbutils.widgets.get("target_catalog")
target_schema = dbutils.widgets.get("target_schema")
sync_mode = dbutils.widgets.get("sync_mode")
watermark_column = dbutils.widgets.get("watermark_column")
cdc_change_table = dbutils.widgets.get("cdc_change_table")
jdbc_url = dbutils.widgets.get("jdbc_url")
jdbc_user = dbutils.widgets.get("jdbc_user")
jdbc_password_secret = dbutils.widgets.get("jdbc_password_secret")
primary_keys = [k.strip() for k in dbutils.widgets.get("primary_keys").split(",")]
sequence_by = dbutils.widgets.get("sequence_by")

target_table_name = source_table.split(".")[-1].lower() if source_table else "sync_table"
target_fqn = f"{target_catalog}.{target_schema}.{target_table_name}"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Imports and Helpers

# COMMAND ----------

import dlt
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from dataclasses import dataclass, field
from typing import List, Optional
from datetime import datetime

spark = SparkSession.builder.getOrCreate()


def _resolve_password(secret_ref: str) -> str:
    scope, key = secret_ref.split("/", 1)
    return dbutils.secrets.get(scope=scope.strip(), key=key.strip())


def _jdbc_read(query: str) -> DataFrame:
    """Execute a JDBC query against the source system."""
    return (spark.read.format("jdbc")
            .option("url", jdbc_url).option("user", jdbc_user)
            .option("password", _resolve_password(jdbc_password_secret))
            .option("query", query).load())


@dataclass
class SyncCheckpoint:
    """Tracks state of an incremental sync run."""
    source_table: str
    target_table: str
    sync_mode: str
    last_watermark: Optional[str] = None
    rows_synced: int = 0
    sync_started_at: datetime = field(default_factory=datetime.utcnow)
    sync_completed_at: Optional[datetime] = None
    status: str = "running"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. CDC Streaming Table
# MAGIC
# MAGIC Reads CDC records from source change table and applies them via
# MAGIC `APPLY CHANGES INTO`.  Expects `_op` (I/U/D/T) and a sequence column.

# COMMAND ----------

@dlt.view(
    name=f"raw_cdc_{target_table_name}",
    comment=f"Raw CDC stream from {source_type}: {cdc_change_table}",
)
def raw_cdc_view():
    """Ingest raw CDC records from the source change table via JDBC."""
    if not cdc_change_table:
        raise ValueError("cdc_change_table must be set for CDC mode")
    return _jdbc_read(f"SELECT * FROM {cdc_change_table}")


dlt.create_streaming_table(
    name=target_table_name,
    comment=f"CDC-synchronised mirror of {source_type}.{source_table}",
    table_properties={
        "quality": "bronze",
        "pipelines.reset.allowed": "false",
        "delta.enableChangeDataFeed": "true",
        "source_system": source_type,
        "source_table": source_table,
        "sync_mode": "cdc",
    },
)

dlt.apply_changes(
    target=target_table_name,
    source=f"raw_cdc_{target_table_name}",
    keys=primary_keys,
    sequence_by=F.col(sequence_by),
    apply_as_deletes=F.expr("_op = 'D'"),
    apply_as_truncates=F.expr("_op = 'T'"),
    column_list=None,
    stored_as_scd_type=1,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Watermark-Based Incremental Table
# MAGIC
# MAGIC Uses a high-watermark column to pull only new/changed rows since the
# MAGIC last recorded sync.

# COMMAND ----------

@dlt.table(
    name=f"{target_table_name}_watermark",
    comment=f"Watermark-incremental mirror of {source_type}.{source_table}",
    table_properties={
        "quality": "bronze",
        "delta.enableChangeDataFeed": "true",
        "source_system": source_type,
        "sync_mode": "watermark",
    },
)
def watermark_incremental():
    """Pull incremental data using a watermark column."""
    status_table = f"{target_catalog}.{target_schema}.sync_status"
    last_wm = None
    try:
        row = spark.sql(f"""
            SELECT MAX(last_watermark) AS hwm FROM {status_table}
            WHERE target_table = '{target_fqn}_watermark' AND status = 'completed'
        """).first()
        if row and row["hwm"]:
            last_wm = row["hwm"]
    except Exception:
        pass  # Table may not exist on first run

    if last_wm:
        query = f"SELECT * FROM {source_table} WHERE {watermark_column} > '{last_wm}' ORDER BY {watermark_column}"
    else:
        query = f"SELECT * FROM {source_table} ORDER BY {watermark_column}"

    df = _jdbc_read(query)
    return (df.withColumn("_sync_timestamp", F.current_timestamp())
              .withColumn("_sync_source", F.lit(f"{source_type}:{source_table}")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Data Quality Expectations

# COMMAND ----------

pk_not_null = " AND ".join([f"{k} IS NOT NULL" for k in primary_keys])


@dlt.table(
    name=f"{target_table_name}_validated",
    comment=f"Quality-validated layer for {target_table_name}",
    table_properties={"quality": "silver", "source_system": source_type},
)
@dlt.expect("primary_key_not_null", pk_not_null)
@dlt.expect("watermark_not_null", f"{watermark_column} IS NOT NULL")
@dlt.expect_or_drop("no_future_timestamps", f"{watermark_column} <= current_timestamp()")
def validated_sync():
    """Apply quality rules to the synchronised data."""
    src = target_table_name if sync_mode == "cdc" else f"{target_table_name}_watermark"
    return dlt.read(src)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Sync Status Tracking Table

# COMMAND ----------

@dlt.table(
    name="sync_status",
    comment="Operational log of incremental sync runs.",
    table_properties={"quality": "gold", "pipelines.reset.allowed": "false"},
)
def sync_status_table():
    """Append-only sync execution log and watermark state store."""
    from pyspark.sql.types import StructType, StructField, StringType, LongType, TimestampType
    return spark.createDataFrame([], StructType([
        StructField("source_system", StringType()), StructField("source_table", StringType()),
        StructField("target_table", StringType()), StructField("sync_mode", StringType()),
        StructField("last_watermark", StringType(), True), StructField("rows_synced", LongType()),
        StructField("sync_started_at", TimestampType()), StructField("sync_completed_at", TimestampType(), True),
        StructField("status", StringType()), StructField("error_message", StringType(), True),
    ]))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Sync Completion Recorder

# COMMAND ----------

def record_sync_completion(checkpoint: SyncCheckpoint, error_message: Optional[str] = None) -> None:
    """Append a sync completion record to the status tracking table."""
    checkpoint.sync_completed_at = datetime.utcnow()
    checkpoint.status = "completed" if not error_message else "failed"
    status_table = f"{target_catalog}.{target_schema}.sync_status"
    row = spark.createDataFrame([{
        "source_system": source_type, "source_table": checkpoint.source_table,
        "target_table": checkpoint.target_table, "sync_mode": checkpoint.sync_mode,
        "last_watermark": checkpoint.last_watermark, "rows_synced": checkpoint.rows_synced,
        "sync_started_at": checkpoint.sync_started_at, "sync_completed_at": checkpoint.sync_completed_at,
        "status": checkpoint.status, "error_message": error_message,
    }])
    row.write.format("delta").mode("append").saveAsTable(status_table)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Watermark Merge Utility

# COMMAND ----------

def merge_watermark_to_target(staging: str, target: str, keys: List[str], wm_col: str) -> int:
    """MERGE staged watermark rows into the final target table."""
    join_cond = " AND ".join([f"t.{k} = s.{k}" for k in keys])
    cols = [c for c in spark.table(staging).columns if not c.startswith("_sync_")]
    update = ", ".join([f"t.{c} = s.{c}" for c in cols])
    ins_cols, ins_vals = ", ".join(cols), ", ".join([f"s.{c}" for c in cols])
    result = spark.sql(f"""
        MERGE INTO {target} AS t
        USING (SELECT *, ROW_NUMBER() OVER (PARTITION BY {', '.join(keys)} ORDER BY {wm_col} DESC) AS _rn
               FROM {staging}) AS s
        ON {join_cond} AND s._rn = 1
        WHEN MATCHED THEN UPDATE SET {update}
        WHEN NOT MATCHED AND s._rn = 1 THEN INSERT ({ins_cols}) VALUES ({ins_vals})
    """)
    return result.first()["num_affected_rows"] if "num_affected_rows" in result.columns else -1

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Pipeline Summary

# COMMAND ----------

print("\n" + "=" * 60)
print("  Lakeflow Incremental Sync — Pipeline Config")
print("=" * 60)
print(f"  Source system     : {source_type}")
print(f"  Source table      : {source_table}")
print(f"  Target            : {target_fqn}")
print(f"  Sync mode         : {sync_mode}")
print(f"  Primary keys      : {', '.join(primary_keys)}")
if sync_mode == "cdc":
    print(f"  CDC change table  : {cdc_change_table}")
    print(f"  Sequence by       : {sequence_by}")
else:
    print(f"  Watermark column  : {watermark_column}")
print(f"  Status table      : {target_catalog}.{target_schema}.sync_status")
print("=" * 60)
print("\nDeploy as a DLT pipeline via Workflows > Delta Live Tables.")
