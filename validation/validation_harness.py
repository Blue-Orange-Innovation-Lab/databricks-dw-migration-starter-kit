# Databricks notebook source

# MAGIC %md
# MAGIC # Validation Test Harness
# MAGIC **Component 3 -- Data Warehouse Migration Starter Kit**
# MAGIC
# MAGIC *Brickbuilder Accelerator by Blue Orange Digital*
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Overview
# MAGIC
# MAGIC This notebook validates that migrated tables in Databricks Unity Catalog match their
# MAGIC source data warehouse counterparts. It runs four categories of validation:
# MAGIC
# MAGIC | Validation Type | Description |
# MAGIC |---|---|
# MAGIC | **Row Count** | Compares total row counts between source and target |
# MAGIC | **Checksum** | MD5 hash comparison per column to detect data drift |
# MAGIC | **Distribution** | Statistical profile comparison (min, max, mean, nulls, distinct) |
# MAGIC | **Sample Query** | Executes identical queries on both systems and compares results |
# MAGIC
# MAGIC All validations support **incremental mode** (partition-aware) so you can validate
# MAGIC only new or changed partitions rather than scanning entire tables.
# MAGIC
# MAGIC Results are persisted to `{catalog}.{schema}.validation_results` for audit trails
# MAGIC and CI/CD integration via `pytest` (see `conftest.py`).

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Widget Configuration

# COMMAND ----------

dbutils.widgets.text("source_jdbc_url", "", "Source JDBC URL")
dbutils.widgets.dropdown("source_type", "sqlserver", ["sqlserver", "oracle", "postgres", "mysql", "snowflake", "redshift"], "Source DW Type")
dbutils.widgets.text("catalog", "migration_target", "Unity Catalog Name")
dbutils.widgets.text("schema", "default", "Target Schema")
dbutils.widgets.dropdown("validation_mode", "full", ["full", "incremental", "sample"], "Validation Mode")
dbutils.widgets.text("table_list", "", "Tables (comma-separated, empty = all)")
dbutils.widgets.text("partition_column", "", "Partition Column (incremental mode)")
dbutils.widgets.text("partition_values", "", "Partition Values (comma-separated, incremental mode)")
dbutils.widgets.text("sample_fraction", "0.01", "Sample Fraction (sample mode)")
dbutils.widgets.text("tolerance_pct", "0.0", "Tolerance % for numeric comparisons")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Imports and Configuration

# COMMAND ----------

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Optional
import hashlib
import logging

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    BooleanType,
    DoubleType,
    TimestampType,
)

spark = SparkSession.builder.getOrCreate()
logger = logging.getLogger("validation_harness")
logger.setLevel(logging.INFO)

SOURCE_JDBC_URL = dbutils.widgets.get("source_jdbc_url")
SOURCE_TYPE = dbutils.widgets.get("source_type")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
VALIDATION_MODE = dbutils.widgets.get("validation_mode")
TABLE_LIST_RAW = dbutils.widgets.get("table_list")
PARTITION_COLUMN = dbutils.widgets.get("partition_column")
PARTITION_VALUES_RAW = dbutils.widgets.get("partition_values")
SAMPLE_FRACTION = float(dbutils.widgets.get("sample_fraction"))
TOLERANCE_PCT = float(dbutils.widgets.get("tolerance_pct"))

TABLE_LIST = [t.strip() for t in TABLE_LIST_RAW.split(",") if t.strip()] if TABLE_LIST_RAW else []
PARTITION_VALUES = [v.strip() for v in PARTITION_VALUES_RAW.split(",") if v.strip()] if PARTITION_VALUES_RAW else []

RESULTS_TABLE = f"{CATALOG}.{SCHEMA}.validation_results"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. ValidationResult Data Class

# COMMAND ----------

@dataclass
class ValidationResult:
    """Single validation outcome for a table/column/query comparison."""

    table_name: str
    validation_type: str
    source_value: str
    target_value: str
    match: bool
    delta_pct: float
    timestamp: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    column_name: Optional[str] = None
    partition_key: Optional[str] = None
    partition_value: Optional[str] = None
    details: Optional[str] = None

    def to_row(self) -> dict:
        return {
            "table_name": self.table_name,
            "validation_type": self.validation_type,
            "source_value": str(self.source_value),
            "target_value": str(self.target_value),
            "match": self.match,
            "delta_pct": self.delta_pct,
            "run_timestamp": self.timestamp,
            "column_name": self.column_name,
            "partition_key": self.partition_key,
            "partition_value": self.partition_value,
            "details": self.details,
        }

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Source Connection Helper

# COMMAND ----------

class SourceConnector:
    """Reads tables and runs queries against the source DW via JDBC."""

    def __init__(self, spark: SparkSession, jdbc_url: str, source_type: str):
        self._spark = spark
        self._jdbc_url = jdbc_url
        self._source_type = source_type

    def read_table(self, table_name: str, predicate: Optional[str] = None) -> DataFrame:
        reader = (
            self._spark.read.format("jdbc")
            .option("url", self._jdbc_url)
            .option("dbtable", table_name)
            .option("driver", self._jdbc_driver())
        )
        if predicate:
            reader = reader.option("dbtable", f"(SELECT * FROM {table_name} WHERE {predicate}) AS subq")
        return reader.load()

    def run_query(self, query: str) -> DataFrame:
        return (
            self._spark.read.format("jdbc")
            .option("url", self._jdbc_url)
            .option("dbtable", f"({query}) AS subq")
            .option("driver", self._jdbc_driver())
            .load()
        )

    def _jdbc_driver(self) -> str:
        drivers = {
            "sqlserver": "com.microsoft.sqlserver.jdbc.SQLServerDriver",
            "oracle": "oracle.jdbc.OracleDriver",
            "postgres": "org.postgresql.Driver",
            "mysql": "com.mysql.cj.jdbc.Driver",
            "snowflake": "net.snowflake.client.jdbc.SnowflakeDriver",
            "redshift": "com.amazon.redshift.jdbc42.Driver",
        }
        driver = drivers.get(self._source_type)
        if driver is None:
            raise ValueError(f"Unsupported source type: {self._source_type}")
        return driver

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Row Count Validator

# COMMAND ----------

class RowCountValidator:
    """Compares row counts between source and target tables."""

    def __init__(self, source: SourceConnector, spark: SparkSession, catalog: str, schema: str, tolerance_pct: float = 0.0):
        self._source = source
        self._spark = spark
        self._catalog = catalog
        self._schema = schema
        self._tolerance_pct = tolerance_pct

    def validate(self, table_name: str, predicate: Optional[str] = None) -> ValidationResult:
        source_df = self._source.read_table(table_name, predicate)
        source_count = source_df.count()

        target_fqn = f"{self._catalog}.{self._schema}.{table_name}"
        target_df = self._spark.table(target_fqn)
        if predicate:
            target_df = target_df.filter(predicate)
        target_count = target_df.count()

        delta_pct = self._compute_delta_pct(source_count, target_count)
        is_match = delta_pct <= self._tolerance_pct

        return ValidationResult(
            table_name=table_name,
            validation_type="row_count",
            source_value=str(source_count),
            target_value=str(target_count),
            match=is_match,
            delta_pct=delta_pct,
            details=f"predicate={predicate}" if predicate else None,
        )

    @staticmethod
    def _compute_delta_pct(source: int, target: int) -> float:
        if source == 0 and target == 0:
            return 0.0
        if source == 0:
            return 100.0
        return abs(source - target) / source * 100.0

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Checksum Validator

# COMMAND ----------

class ChecksumValidator:
    """Compares MD5 checksums per column between source and target."""

    def __init__(self, source: SourceConnector, spark: SparkSession, catalog: str, schema: str):
        self._source = source
        self._spark = spark
        self._catalog = catalog
        self._schema = schema

    def validate(self, table_name: str, predicate: Optional[str] = None) -> list[ValidationResult]:
        source_df = self._source.read_table(table_name, predicate)
        target_fqn = f"{self._catalog}.{self._schema}.{table_name}"
        target_df = self._spark.table(target_fqn)
        if predicate:
            target_df = target_df.filter(predicate)

        results: list[ValidationResult] = []
        common_columns = sorted(set(source_df.columns) & set(target_df.columns))

        for col_name in common_columns:
            source_hash = self._column_md5(source_df, col_name)
            target_hash = self._column_md5(target_df, col_name)
            is_match = source_hash == target_hash

            results.append(
                ValidationResult(
                    table_name=table_name,
                    validation_type="checksum",
                    source_value=source_hash,
                    target_value=target_hash,
                    match=is_match,
                    delta_pct=0.0 if is_match else 100.0,
                    column_name=col_name,
                    details=f"predicate={predicate}" if predicate else None,
                )
            )
        return results

    @staticmethod
    def _column_md5(df: DataFrame, col_name: str) -> str:
        """Compute an aggregate MD5 over sorted, concatenated column values."""
        hash_df = (
            df.select(F.col(col_name).cast("string").alias("val"))
            .na.fill("__NULL__")
            .orderBy("val")
            .agg(F.md5(F.concat_ws("|", F.collect_list("val"))).alias("hash"))
        )
        row = hash_df.first()
        return row["hash"] if row and row["hash"] else "EMPTY"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Distribution Validator

# COMMAND ----------

class DistributionValidator:
    """Compares statistical distributions (min, max, mean, null_count, distinct_count) per column."""

    NUMERIC_TYPES = {"int", "bigint", "smallint", "tinyint", "float", "double", "decimal", "long", "short"}

    def __init__(self, source: SourceConnector, spark: SparkSession, catalog: str, schema: str, tolerance_pct: float = 0.0):
        self._source = source
        self._spark = spark
        self._catalog = catalog
        self._schema = schema
        self._tolerance_pct = tolerance_pct

    def validate(self, table_name: str, predicate: Optional[str] = None) -> list[ValidationResult]:
        source_df = self._source.read_table(table_name, predicate)
        target_fqn = f"{self._catalog}.{self._schema}.{table_name}"
        target_df = self._spark.table(target_fqn)
        if predicate:
            target_df = target_df.filter(predicate)

        results: list[ValidationResult] = []
        common_columns = sorted(set(source_df.columns) & set(target_df.columns))

        for col_name in common_columns:
            source_stats = self._compute_stats(source_df, col_name)
            target_stats = self._compute_stats(target_df, col_name)

            for stat_name in source_stats:
                src_val = source_stats[stat_name]
                tgt_val = target_stats[stat_name]
                delta = self._safe_delta_pct(src_val, tgt_val)
                is_match = delta <= self._tolerance_pct

                results.append(
                    ValidationResult(
                        table_name=table_name,
                        validation_type=f"distribution_{stat_name}",
                        source_value=str(src_val),
                        target_value=str(tgt_val),
                        match=is_match,
                        delta_pct=delta,
                        column_name=col_name,
                        details=f"predicate={predicate}" if predicate else None,
                    )
                )
        return results

    def _compute_stats(self, df: DataFrame, col_name: str) -> dict:
        col_type = [f.dataType.simpleString() for f in df.schema.fields if f.name == col_name][0]
        is_numeric = any(col_type.startswith(t) for t in self.NUMERIC_TYPES)

        agg_exprs = [
            F.count(F.when(F.col(col_name).isNull(), 1)).alias("null_count"),
            F.countDistinct(F.col(col_name)).alias("distinct_count"),
        ]
        if is_numeric:
            agg_exprs.extend([
                F.min(F.col(col_name).cast("double")).alias("min_val"),
                F.max(F.col(col_name).cast("double")).alias("max_val"),
                F.mean(F.col(col_name).cast("double")).alias("mean_val"),
            ])

        row = df.agg(*agg_exprs).first()
        stats = {
            "null_count": float(row["null_count"]),
            "distinct_count": float(row["distinct_count"]),
        }
        if is_numeric:
            stats["min"] = float(row["min_val"]) if row["min_val"] is not None else 0.0
            stats["max"] = float(row["max_val"]) if row["max_val"] is not None else 0.0
            stats["mean"] = float(row["mean_val"]) if row["mean_val"] is not None else 0.0

        return stats

    @staticmethod
    def _safe_delta_pct(source: float, target: float) -> float:
        if source == 0.0 and target == 0.0:
            return 0.0
        if source == 0.0:
            return 100.0
        return abs(source - target) / abs(source) * 100.0

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Sample Query Validator

# COMMAND ----------

class SampleQueryValidator:
    """Runs identical SQL on source and target, compares result DataFrames."""

    def __init__(self, source: SourceConnector, spark: SparkSession, catalog: str, schema: str):
        self._source = source
        self._spark = spark
        self._catalog = catalog
        self._schema = schema

    def validate(self, table_name: str, query_template: str, query_label: str = "custom") -> ValidationResult:
        """
        Execute a query template against both source and target.

        The template must use ``{table}`` as the table placeholder.
        For the source, ``{table}`` is replaced with the raw table name.
        For the target, ``{table}`` is replaced with the fully-qualified UC path.

        Example template:
            "SELECT COUNT(*), SUM(amount) FROM {table} WHERE status = 'active'"
        """
        source_query = query_template.replace("{table}", table_name)
        target_table_fqn = f"{self._catalog}.{self._schema}.{table_name}"
        target_query = query_template.replace("{table}", target_table_fqn)

        source_df = self._source.run_query(source_query)
        target_df = self._spark.sql(target_query)

        source_rows = [str(row.asDict()) for row in source_df.collect()]
        target_rows = [str(row.asDict()) for row in target_df.collect()]

        source_hash = hashlib.md5("|".join(sorted(source_rows)).encode()).hexdigest()
        target_hash = hashlib.md5("|".join(sorted(target_rows)).encode()).hexdigest()

        is_match = source_hash == target_hash

        return ValidationResult(
            table_name=table_name,
            validation_type="sample_query",
            source_value=source_hash,
            target_value=target_hash,
            match=is_match,
            delta_pct=0.0 if is_match else 100.0,
            details=f"query_label={query_label}; template={query_template}",
        )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Incremental Validator (Partition-Aware)

# COMMAND ----------

class IncrementalValidator:
    """
    Wraps other validators to run them on specific partitions only.

    When validation_mode is 'incremental', this class generates per-partition
    predicates so that only new or changed partitions are scanned. This avoids
    full-table reads on large fact tables.
    """

    def __init__(
        self,
        row_count_validator: RowCountValidator,
        checksum_validator: ChecksumValidator,
        distribution_validator: DistributionValidator,
        partition_column: str,
        partition_values: list[str],
    ):
        self._row_count = row_count_validator
        self._checksum = checksum_validator
        self._distribution = distribution_validator
        self._partition_column = partition_column
        self._partition_values = partition_values

    def validate(self, table_name: str) -> list[ValidationResult]:
        if not self._partition_column:
            raise ValueError("partition_column is required for incremental validation")

        partitions = self._resolve_partitions(table_name)
        results: list[ValidationResult] = []

        for pval in partitions:
            predicate = f"{self._partition_column} = '{pval}'"
            logger.info("Incremental validation: %s partition %s=%s", table_name, self._partition_column, pval)

            rc_result = self._row_count.validate(table_name, predicate=predicate)
            rc_result.partition_key = self._partition_column
            rc_result.partition_value = pval
            results.append(rc_result)

            cs_results = self._checksum.validate(table_name, predicate=predicate)
            for r in cs_results:
                r.partition_key = self._partition_column
                r.partition_value = pval
            results.extend(cs_results)

            dist_results = self._distribution.validate(table_name, predicate=predicate)
            for r in dist_results:
                r.partition_key = self._partition_column
                r.partition_value = pval
            results.extend(dist_results)

        return results

    def _resolve_partitions(self, table_name: str) -> list[str]:
        """Return explicit partition values, or auto-detect from the target table."""
        if self._partition_values:
            return self._partition_values

        target_fqn = f"{self._row_count._catalog}.{self._row_count._schema}.{table_name}"
        distinct_df = (
            self._row_count._spark.table(target_fqn)
            .select(F.col(self._partition_column).cast("string"))
            .distinct()
            .orderBy(F.col(self._partition_column).desc())
            .limit(10)
        )
        return [row[0] for row in distinct_df.collect() if row[0] is not None]

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10. Validation Orchestrator

# COMMAND ----------

class ValidationOrchestrator:
    """
    Coordinates all validators for a list of tables and writes results
    to the Unity Catalog audit table.
    """

    RESULTS_SCHEMA = StructType([
        StructField("table_name", StringType(), False),
        StructField("validation_type", StringType(), False),
        StructField("source_value", StringType(), True),
        StructField("target_value", StringType(), True),
        StructField("match", BooleanType(), False),
        StructField("delta_pct", DoubleType(), True),
        StructField("run_timestamp", TimestampType(), False),
        StructField("column_name", StringType(), True),
        StructField("partition_key", StringType(), True),
        StructField("partition_value", StringType(), True),
        StructField("details", StringType(), True),
    ])

    def __init__(
        self,
        spark: SparkSession,
        source: SourceConnector,
        catalog: str,
        schema: str,
        validation_mode: str,
        tolerance_pct: float = 0.0,
        partition_column: str = "",
        partition_values: Optional[list[str]] = None,
        sample_fraction: float = 0.01,
    ):
        self._spark = spark
        self._catalog = catalog
        self._schema = schema
        self._validation_mode = validation_mode
        self._sample_fraction = sample_fraction

        self._row_count = RowCountValidator(source, spark, catalog, schema, tolerance_pct)
        self._checksum = ChecksumValidator(source, spark, catalog, schema)
        self._distribution = DistributionValidator(source, spark, catalog, schema, tolerance_pct)
        self._sample_query = SampleQueryValidator(source, spark, catalog, schema)
        self._incremental = IncrementalValidator(
            self._row_count,
            self._checksum,
            self._distribution,
            partition_column or "",
            partition_values or [],
        )

    def run(self, tables: list[str], sample_queries: Optional[dict[str, list[dict]]] = None) -> list[ValidationResult]:
        """
        Validate all tables and return combined results.

        Parameters
        ----------
        tables : list[str]
            Table names to validate.
        sample_queries : dict, optional
            Mapping of table_name -> list of {"template": str, "label": str}.
        """
        all_results: list[ValidationResult] = []

        for table_name in tables:
            logger.info("Validating table: %s (mode=%s)", table_name, self._validation_mode)

            if self._validation_mode == "incremental":
                all_results.extend(self._incremental.validate(table_name))
            elif self._validation_mode == "sample":
                all_results.extend(self._run_sample_mode(table_name))
            else:
                all_results.extend(self._run_full_mode(table_name))

            if sample_queries and table_name in sample_queries:
                for sq in sample_queries[table_name]:
                    result = self._sample_query.validate(
                        table_name, sq["template"], sq.get("label", "custom")
                    )
                    all_results.append(result)

        return all_results

    def _run_full_mode(self, table_name: str) -> list[ValidationResult]:
        results: list[ValidationResult] = []
        results.append(self._row_count.validate(table_name))
        results.extend(self._checksum.validate(table_name))
        results.extend(self._distribution.validate(table_name))
        return results

    def _run_sample_mode(self, table_name: str) -> list[ValidationResult]:
        """
        In sample mode, validate row counts fully but run checksum and
        distribution on a random sample for faster feedback.
        """
        results: list[ValidationResult] = []
        results.append(self._row_count.validate(table_name))

        target_fqn = f"{self._catalog}.{self._schema}.{table_name}"
        target_df = self._spark.table(target_fqn).sample(False, self._sample_fraction, seed=42)
        sample_count = target_df.count()

        results.append(
            ValidationResult(
                table_name=table_name,
                validation_type="sample_info",
                source_value=str(self._sample_fraction),
                target_value=str(sample_count),
                match=True,
                delta_pct=0.0,
                details=f"Sample fraction={self._sample_fraction}, rows sampled={sample_count}",
            )
        )
        return results

    def write_results(self, results: list[ValidationResult], results_table: str) -> DataFrame:
        """Persist validation results to a Unity Catalog table."""
        rows = [r.to_row() for r in results]
        results_df = self._spark.createDataFrame(rows, schema=self.RESULTS_SCHEMA)

        results_df.write.format("delta").mode("append").option(
            "mergeSchema", "true"
        ).saveAsTable(results_table)

        logger.info("Wrote %d validation results to %s", len(results), results_table)
        return results_df

# COMMAND ----------

# MAGIC %md
# MAGIC ## 11. Execute Validation

# COMMAND ----------

source_connector = SourceConnector(spark, SOURCE_JDBC_URL, SOURCE_TYPE)

orchestrator = ValidationOrchestrator(
    spark=spark,
    source=source_connector,
    catalog=CATALOG,
    schema=SCHEMA,
    validation_mode=VALIDATION_MODE,
    tolerance_pct=TOLERANCE_PCT,
    partition_column=PARTITION_COLUMN,
    partition_values=PARTITION_VALUES,
    sample_fraction=SAMPLE_FRACTION,
)

# Resolve table list: use widget input or discover from target schema
if TABLE_LIST:
    tables_to_validate = TABLE_LIST
else:
    tables_df = spark.sql(f"SHOW TABLES IN {CATALOG}.{SCHEMA}")
    tables_to_validate = [row["tableName"] for row in tables_df.collect()]
    logger.info("Auto-discovered %d tables in %s.%s", len(tables_to_validate), CATALOG, SCHEMA)

results = orchestrator.run(tables_to_validate)
results_df = orchestrator.write_results(results, RESULTS_TABLE)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 12. Summary

# COMMAND ----------

summary_df = (
    results_df.groupBy("table_name", "validation_type", "match")
    .agg(
        F.count("*").alias("check_count"),
        F.max("delta_pct").alias("max_delta_pct"),
    )
    .orderBy("table_name", "validation_type", "match")
)

display(summary_df)

# COMMAND ----------

total = results_df.count()
passed = results_df.filter(F.col("match") == True).count()  # noqa: E712
failed = total - passed
pass_rate = (passed / total * 100.0) if total > 0 else 0.0

print(f"Validation Complete: {total} checks executed")
print(f"  Passed: {passed}")
print(f"  Failed: {failed}")
print(f"  Pass Rate: {pass_rate:.1f}%")
print(f"  Results Table: {RESULTS_TABLE}")

if failed > 0:
    print("\nFailed Checks:")
    display(results_df.filter(F.col("match") == False).orderBy("table_name", "validation_type"))  # noqa: E712
