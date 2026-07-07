# Databricks notebook source

# MAGIC %md
# MAGIC # Schema Assessment Notebook
# MAGIC **Component 1 -- Data Warehouse Migration Starter Kit**
# MAGIC
# MAGIC *Brickbuilder Accelerator by Blue Orange Digital*
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC This notebook performs an automated assessment of a source data warehouse and produces a
# MAGIC prioritised migration manifest for onboarding tables into Databricks / Unity Catalog.
# MAGIC
# MAGIC **Supported Sources:** Teradata, Snowflake, Oracle, SQL Server
# MAGIC
# MAGIC **Outputs:**
# MAGIC - Unity Catalog table `{catalog}.{schema}.migration_manifest`
# MAGIC - CSV export at `/Volumes/{catalog}/{schema}/migration_exports/migration_manifest.csv`
# MAGIC
# MAGIC **Workflow:**
# MAGIC 1. Connect to the source warehouse via JDBC
# MAGIC 2. Extract table metadata (columns, row counts, constraints, dependencies)
# MAGIC 3. Classify tables as **hot / warm / cold** based on size, recency, and access frequency
# MAGIC 4. Score migration complexity per table
# MAGIC 5. Generate a prioritised migration manifest (hot-first, then ascending complexity)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Widget Configuration

# COMMAND ----------

# --- Widget Configuration ---

dbutils.widgets.dropdown(
    "source_type",
    "sqlserver",
    ["teradata", "snowflake", "oracle", "sqlserver"],
    "Source Warehouse Type",
)
dbutils.widgets.text("jdbc_url", "", "JDBC Connection URL")
dbutils.widgets.text("jdbc_user", "", "JDBC Username")
dbutils.widgets.text("jdbc_password", "", "JDBC Password (or secret scope:key)")
dbutils.widgets.text("source_catalog", "", "Source Catalog / Database")
dbutils.widgets.text("source_schema", "", "Source Schema")
dbutils.widgets.text("target_catalog", "migration_hub", "Target Unity Catalog")
dbutils.widgets.text("target_schema", "assessment", "Target Schema")
dbutils.widgets.text("hot_row_threshold", "100000", "Hot Table Row Threshold")
dbutils.widgets.text("cold_days_threshold", "365", "Cold Table Days Since Modified")

source_type = dbutils.widgets.get("source_type")
jdbc_url = dbutils.widgets.get("jdbc_url")
jdbc_user = dbutils.widgets.get("jdbc_user")
jdbc_password_raw = dbutils.widgets.get("jdbc_password")
source_catalog = dbutils.widgets.get("source_catalog")
source_schema = dbutils.widgets.get("source_schema")
target_catalog = dbutils.widgets.get("target_catalog")
target_schema = dbutils.widgets.get("target_schema")
hot_row_threshold = int(dbutils.widgets.get("hot_row_threshold"))
cold_days_threshold = int(dbutils.widgets.get("cold_days_threshold"))

# Resolve password from Databricks secret scope if formatted as "scope:key"
if ":" in jdbc_password_raw and not jdbc_password_raw.startswith("jdbc:"):
    scope, key = jdbc_password_raw.split(":", 1)
    jdbc_password = dbutils.secrets.get(scope=scope, key=key)
    print(f"[INFO] Password resolved from secret scope '{scope}'")
else:
    jdbc_password = jdbc_password_raw

print(f"[INFO] Source type     : {source_type}")
print(f"[INFO] Source catalog  : {source_catalog}")
print(f"[INFO] Source schema   : {source_schema}")
print(f"[INFO] Target          : {target_catalog}.{target_schema}.migration_manifest")
print(f"[INFO] Hot threshold   : {hot_row_threshold:,} rows")
print(f"[INFO] Cold threshold  : {cold_days_threshold} days since modified")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Imports and Data Structures

# COMMAND ----------

# --- Imports and Data Structures ---

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Dict, List, Optional
import json

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

spark = SparkSession.builder.getOrCreate()


@dataclass
class ColumnMetadata:
    """Metadata for a single column in the source table."""

    name: str
    data_type: str
    is_nullable: bool
    ordinal_position: int
    character_max_length: Optional[int] = None
    numeric_precision: Optional[int] = None


@dataclass
class TableMetadata:
    """Full metadata for a single source table."""

    catalog_name: str
    schema_name: str
    table_name: str
    table_type: str  # BASE TABLE, VIEW, etc.
    columns: List[ColumnMetadata] = field(default_factory=list)
    row_count: int = 0
    size_bytes: int = 0
    last_modified: Optional[datetime] = None
    foreign_key_count: int = 0
    referenced_by_count: int = 0
    depends_on_views: int = 0


@dataclass
class AssessmentResult:
    """Assessment outcome for a single table."""

    catalog_name: str
    schema_name: str
    table_name: str
    table_type: str
    column_count: int
    row_count: int
    size_bytes: int
    last_modified: Optional[datetime]
    temperature: str  # hot, warm, cold
    complexity_score: int
    complexity_reason: str
    priority_rank: int = 0
    foreign_key_count: int = 0
    referenced_by_count: int = 0
    special_type_count: int = 0

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Source Connector -- JDBC Metadata Extraction

# COMMAND ----------

# --- Source Connector ---

class SourceConnector:
    """Connects to a source data warehouse via JDBC and extracts table metadata.

    Supports Teradata, Snowflake, Oracle, and SQL Server by translating
    information_schema queries into the appropriate dialect.
    """

    # JDBC driver class names per source type
    DRIVER_MAP = {
        "teradata": "com.teradata.jdbc.TeraDriver",
        "snowflake": "net.snowflake.client.jdbc.SnowflakeDriver",
        "oracle": "oracle.jdbc.driver.OracleDriver",
        "sqlserver": "com.microsoft.sqlserver.jdbc.SQLServerDriver",
    }

    # Data types considered "complex" for migration scoring
    COMPLEX_TYPES = {
        "xml", "json", "jsonb", "clob", "nclob", "blob",
        "geography", "geometry", "hierarchyid", "sql_variant",
        "sdo_geometry", "xmltype", "st_geometry", "array", "struct",
        "variant", "object", "binary", "varbinary", "image",
    }

    def __init__(
        self,
        spark_session: SparkSession,
        source_type: str,
        jdbc_url: str,
        jdbc_user: str,
        jdbc_password: str,
        source_catalog: str,
        source_schema: str,
    ):
        self.spark = spark_session
        self.source_type = source_type
        self.jdbc_url = jdbc_url
        self.jdbc_user = jdbc_user
        self.jdbc_password = jdbc_password
        self.source_catalog = source_catalog
        self.source_schema = source_schema
        self.driver = self.DRIVER_MAP.get(source_type)
        if not self.driver:
            raise ValueError(
                f"Unsupported source type '{source_type}'. "
                f"Supported: {list(self.DRIVER_MAP.keys())}"
            )

    def _jdbc_read(self, query: str):
        """Execute a JDBC query and return a Spark DataFrame."""
        return (
            self.spark.read.format("jdbc")
            .option("url", self.jdbc_url)
            .option("user", self.jdbc_user)
            .option("password", self.jdbc_password)
            .option("driver", self.driver)
            .option("query", query)
            .load()
        )

    def _build_table_list_query(self) -> str:
        """Build the information_schema query for listing tables and views."""
        if self.source_type == "teradata":
            return f"""
                SELECT DatabaseName AS table_catalog,
                       DatabaseName AS table_schema,
                       TableName    AS table_name,
                       CASE WHEN TableKind = 'T' THEN 'BASE TABLE'
                            WHEN TableKind = 'V' THEN 'VIEW'
                            ELSE TableKind END AS table_type
                FROM DBC.TablesV
                WHERE DatabaseName = '{self.source_schema}'
                  AND TableKind IN ('T', 'V')
            """
        elif self.source_type == "oracle":
            return f"""
                SELECT '{self.source_catalog}' AS table_catalog,
                       OWNER                   AS table_schema,
                       OBJECT_NAME             AS table_name,
                       CASE OBJECT_TYPE
                           WHEN 'TABLE' THEN 'BASE TABLE'
                           ELSE OBJECT_TYPE END AS table_type
                FROM ALL_OBJECTS
                WHERE OWNER = '{self.source_schema}'
                  AND OBJECT_TYPE IN ('TABLE', 'VIEW')
            """
        else:
            # SQL Server and Snowflake both support INFORMATION_SCHEMA
            return f"""
                SELECT TABLE_CATALOG  AS table_catalog,
                       TABLE_SCHEMA   AS table_schema,
                       TABLE_NAME     AS table_name,
                       TABLE_TYPE     AS table_type
                FROM {self.source_catalog}.INFORMATION_SCHEMA.TABLES
                WHERE TABLE_SCHEMA = '{self.source_schema}'
                  AND TABLE_TYPE IN ('BASE TABLE', 'VIEW')
            """

    def _build_column_query(self, table_name: str) -> str:
        """Build the query to fetch column metadata for a specific table."""
        if self.source_type == "teradata":
            return f"""
                SELECT ColumnName       AS column_name,
                       ColumnType       AS data_type,
                       CASE Nullable WHEN 'Y' THEN 1 ELSE 0 END AS is_nullable,
                       ColumnId         AS ordinal_position,
                       CharType         AS character_max_length,
                       DecimalFractionalDigits AS numeric_precision
                FROM DBC.ColumnsV
                WHERE DatabaseName = '{self.source_schema}'
                  AND TableName    = '{table_name}'
            """
        elif self.source_type == "oracle":
            return f"""
                SELECT COLUMN_NAME      AS column_name,
                       DATA_TYPE        AS data_type,
                       CASE NULLABLE WHEN 'Y' THEN 1 ELSE 0 END AS is_nullable,
                       COLUMN_ID        AS ordinal_position,
                       CHAR_LENGTH      AS character_max_length,
                       DATA_PRECISION   AS numeric_precision
                FROM ALL_TAB_COLUMNS
                WHERE OWNER      = '{self.source_schema}'
                  AND TABLE_NAME = '{table_name}'
            """
        else:
            return f"""
                SELECT COLUMN_NAME           AS column_name,
                       DATA_TYPE             AS data_type,
                       CASE IS_NULLABLE WHEN 'YES' THEN 1 ELSE 0 END AS is_nullable,
                       ORDINAL_POSITION      AS ordinal_position,
                       CHARACTER_MAXIMUM_LENGTH AS character_max_length,
                       NUMERIC_PRECISION     AS numeric_precision
                FROM {self.source_catalog}.INFORMATION_SCHEMA.COLUMNS
                WHERE TABLE_SCHEMA = '{self.source_schema}'
                  AND TABLE_NAME   = '{table_name}'
            """

    def _build_row_count_query(self, table_name: str) -> str:
        """Build a row count query for the given table."""
        if self.source_type == "teradata":
            return f"SELECT CAST(COUNT(*) AS BIGINT) AS cnt FROM {self.source_schema}.{table_name}"
        elif self.source_type == "oracle":
            return f"SELECT COUNT(*) AS cnt FROM {self.source_schema}.{table_name}"
        else:
            return f"SELECT COUNT_BIG(*) AS cnt FROM {self.source_catalog}.{self.source_schema}.{table_name}"

    def _build_fk_count_query(self, table_name: str) -> str:
        """Build a query to count foreign key constraints on a table."""
        if self.source_type == "teradata":
            return f"""
                SELECT COUNT(*) AS fk_count
                FROM DBC.All_RI_ChildrenV
                WHERE ChildDB = '{self.source_schema}'
                  AND ChildTable = '{table_name}'
            """
        elif self.source_type == "oracle":
            return f"""
                SELECT COUNT(*) AS fk_count
                FROM ALL_CONSTRAINTS
                WHERE OWNER = '{self.source_schema}'
                  AND TABLE_NAME = '{table_name}'
                  AND CONSTRAINT_TYPE = 'R'
            """
        else:
            return f"""
                SELECT COUNT(*) AS fk_count
                FROM {self.source_catalog}.INFORMATION_SCHEMA.TABLE_CONSTRAINTS
                WHERE TABLE_SCHEMA    = '{self.source_schema}'
                  AND TABLE_NAME      = '{table_name}'
                  AND CONSTRAINT_TYPE = 'FOREIGN KEY'
            """

    def _build_referenced_by_query(self, table_name: str) -> str:
        """Build a query to count how many other tables reference this one via FK."""
        if self.source_type == "teradata":
            return f"""
                SELECT COUNT(*) AS ref_count
                FROM DBC.All_RI_ParentsV
                WHERE ParentDB = '{self.source_schema}'
                  AND ParentTable = '{table_name}'
            """
        elif self.source_type == "oracle":
            return f"""
                SELECT COUNT(*) AS ref_count
                FROM ALL_CONSTRAINTS ac
                JOIN ALL_CONSTRAINTS rc
                  ON ac.R_CONSTRAINT_NAME = rc.CONSTRAINT_NAME
                 AND ac.R_OWNER = rc.OWNER
                WHERE rc.OWNER = '{self.source_schema}'
                  AND rc.TABLE_NAME = '{table_name}'
                  AND ac.CONSTRAINT_TYPE = 'R'
            """
        else:
            return f"""
                SELECT COUNT(*) AS ref_count
                FROM {self.source_catalog}.INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS rc
                JOIN {self.source_catalog}.INFORMATION_SCHEMA.TABLE_CONSTRAINTS tc
                  ON rc.UNIQUE_CONSTRAINT_NAME = tc.CONSTRAINT_NAME
                 AND rc.UNIQUE_CONSTRAINT_SCHEMA = tc.TABLE_SCHEMA
                WHERE tc.TABLE_SCHEMA = '{self.source_schema}'
                  AND tc.TABLE_NAME   = '{table_name}'
            """

    def extract_metadata(self) -> List[TableMetadata]:
        """Extract metadata for all tables and views in the source schema.

        Returns a list of TableMetadata objects with columns, row counts,
        foreign key counts, and referencing table counts populated.
        """
        print("[INFO] Connecting to source warehouse via JDBC ...")
        try:
            table_list_df = self._jdbc_read(self._build_table_list_query())
        except Exception as e:
            print(f"[ERROR] JDBC connection failed: {e}")
            raise RuntimeError(
                f"Could not connect to {self.source_type} at {self.jdbc_url}. "
                f"Verify the JDBC URL, credentials, and network access. Detail: {e}"
            ) from e

        tables_raw = table_list_df.collect()
        print(f"[INFO] Found {len(tables_raw)} tables/views in {self.source_schema}")

        results: List[TableMetadata] = []
        for idx, row in enumerate(tables_raw, start=1):
            tbl_name = row["table_name"]
            tbl_type = row["table_type"]
            print(f"  [{idx}/{len(tables_raw)}] Scanning {tbl_name} ({tbl_type}) ...")

            meta = TableMetadata(
                catalog_name=row["table_catalog"],
                schema_name=row["table_schema"],
                table_name=tbl_name,
                table_type=tbl_type,
            )

            # --- Column metadata ---
            try:
                col_df = self._jdbc_read(self._build_column_query(tbl_name))
                for col_row in col_df.collect():
                    meta.columns.append(
                        ColumnMetadata(
                            name=col_row["column_name"],
                            data_type=str(col_row["data_type"]).lower(),
                            is_nullable=bool(col_row["is_nullable"]),
                            ordinal_position=int(col_row["ordinal_position"] or 0),
                            character_max_length=(
                                int(col_row["character_max_length"])
                                if col_row["character_max_length"]
                                else None
                            ),
                            numeric_precision=(
                                int(col_row["numeric_precision"])
                                if col_row["numeric_precision"]
                                else None
                            ),
                        )
                    )
            except Exception as e:
                print(f"    [WARN] Could not read columns for {tbl_name}: {e}")

            # --- Row count (skip for views) ---
            if tbl_type == "BASE TABLE":
                try:
                    cnt_df = self._jdbc_read(self._build_row_count_query(tbl_name))
                    meta.row_count = cnt_df.collect()[0]["cnt"]
                except Exception as e:
                    print(f"    [WARN] Could not get row count for {tbl_name}: {e}")

            # --- Foreign key count ---
            try:
                fk_df = self._jdbc_read(self._build_fk_count_query(tbl_name))
                meta.foreign_key_count = fk_df.collect()[0]["fk_count"]
            except Exception:
                pass  # FK metadata not critical

            # --- Referenced-by count ---
            try:
                ref_df = self._jdbc_read(self._build_referenced_by_query(tbl_name))
                meta.referenced_by_count = ref_df.collect()[0]["ref_count"]
            except Exception:
                pass

            results.append(meta)

        print(f"[INFO] Metadata extraction complete for {len(results)} objects")
        return results


print("[INFO] SourceConnector class loaded")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Table Classifier -- Hot / Warm / Cold

# COMMAND ----------

# --- Table Classifier ---

class TableClassifier:
    """Classifies tables into hot, warm, or cold tiers.

    Classification rules:
        - **Hot**: row_count >= hot_row_threshold  OR  modified within 30 days
        - **Cold**: row_count < 1000  AND  modified more than cold_days_threshold ago
        - **Warm**: everything else

    Views are always classified as warm unless they have zero columns (cold).
    """

    def __init__(self, hot_row_threshold: int, cold_days_threshold: int):
        self.hot_row_threshold = hot_row_threshold
        self.cold_days_threshold = cold_days_threshold
        self._now = datetime.utcnow()

    def _days_since_modified(self, last_modified: Optional[datetime]) -> int:
        """Return the number of days since the table was last modified.

        If last_modified is unknown, return -1 to indicate missing data.
        """
        if last_modified is None:
            return -1
        delta = self._now - last_modified
        return max(delta.days, 0)

    def classify(self, table: TableMetadata) -> str:
        """Return 'hot', 'warm', or 'cold' for the given table."""
        if table.table_type == "VIEW":
            return "cold" if len(table.columns) == 0 else "warm"

        days = self._days_since_modified(table.last_modified)

        # Hot: large table or recently modified
        if table.row_count >= self.hot_row_threshold:
            return "hot"
        if 0 <= days <= 30:
            return "hot"

        # Cold: small and stale
        if table.row_count < 1000 and days > self.cold_days_threshold:
            return "cold"

        return "warm"


print("[INFO] TableClassifier class loaded")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Complexity Scorer

# COMMAND ----------

# --- Complexity Scorer ---

class ComplexityScorer:
    """Scores migration complexity for a table on a 1-100 scale.

    Factors and their maximum contribution:
        - Column count                  : up to 25 points
        - Special / complex data types  : up to 25 points
        - Foreign key relationships     : up to 20 points
        - Referenced-by (dependents)    : up to 15 points
        - View (adds baseline cost)     : 15 points if VIEW
    """

    def __init__(self, complex_types: Optional[set] = None):
        self.complex_types = complex_types or SourceConnector.COMPLEX_TYPES

    def score(self, table: TableMetadata) -> tuple:
        """Return (score: int, reason: str) for the table's migration complexity."""
        reasons: List[str] = []
        total = 0

        # --- Column count (0-25) ---
        col_count = len(table.columns)
        col_score = min(25, col_count // 4)
        if col_score > 0:
            reasons.append(f"{col_count} columns (+{col_score})")
        total += col_score

        # --- Special data types (0-25) ---
        special = [
            c for c in table.columns
            if c.data_type in self.complex_types
        ]
        special_score = min(25, len(special) * 5)
        if special_score > 0:
            type_names = sorted({c.data_type for c in special})
            reasons.append(f"complex types [{', '.join(type_names)}] (+{special_score})")
        total += special_score

        # --- Foreign keys (0-20) ---
        fk_score = min(20, table.foreign_key_count * 4)
        if fk_score > 0:
            reasons.append(f"{table.foreign_key_count} FKs (+{fk_score})")
        total += fk_score

        # --- Referenced by other tables (0-15) ---
        ref_score = min(15, table.referenced_by_count * 3)
        if ref_score > 0:
            reasons.append(f"referenced by {table.referenced_by_count} tables (+{ref_score})")
        total += ref_score

        # --- View baseline (0 or 15) ---
        if table.table_type == "VIEW":
            total += 15
            reasons.append("VIEW (+15)")

        total = min(100, total)
        reason_str = "; ".join(reasons) if reasons else "minimal complexity"
        return total, reason_str, len(special)


print("[INFO] ComplexityScorer class loaded")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Migration Manifest Generator

# COMMAND ----------

# --- Migration Manifest Generator ---

class ManifestGenerator:
    """Generates a prioritised migration manifest from assessed table metadata.

    Priority ordering:
        1. Hot tables first, then warm, then cold
        2. Within each temperature tier, ascending complexity (simplest first)
    """

    TEMPERATURE_ORDER = {"hot": 0, "warm": 1, "cold": 2}

    def __init__(
        self,
        classifier: TableClassifier,
        scorer: ComplexityScorer,
    ):
        self.classifier = classifier
        self.scorer = scorer

    def assess(self, tables: List[TableMetadata]) -> List[AssessmentResult]:
        """Run classification and scoring on all tables, returning sorted results."""
        print(f"[INFO] Assessing {len(tables)} tables ...")
        results: List[AssessmentResult] = []

        for table in tables:
            temperature = self.classifier.classify(table)
            complexity, reason, special_count = self.scorer.score(table)

            results.append(
                AssessmentResult(
                    catalog_name=table.catalog_name,
                    schema_name=table.schema_name,
                    table_name=table.table_name,
                    table_type=table.table_type,
                    column_count=len(table.columns),
                    row_count=table.row_count,
                    size_bytes=table.size_bytes,
                    last_modified=table.last_modified,
                    temperature=temperature,
                    complexity_score=complexity,
                    complexity_reason=reason,
                    foreign_key_count=table.foreign_key_count,
                    referenced_by_count=table.referenced_by_count,
                    special_type_count=special_count,
                )
            )

        # Sort: temperature tier ascending, then complexity ascending
        results.sort(
            key=lambda r: (
                self.TEMPERATURE_ORDER.get(r.temperature, 99),
                r.complexity_score,
            )
        )

        # Assign priority rank
        for rank, result in enumerate(results, start=1):
            result.priority_rank = rank

        print(f"[INFO] Assessment complete. {len(results)} tables ranked.")
        return results


print("[INFO] ManifestGenerator class loaded")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Execute Assessment

# COMMAND ----------

# --- Execute Assessment ---

connector = SourceConnector(
    spark_session=spark,
    source_type=source_type,
    jdbc_url=jdbc_url,
    jdbc_user=jdbc_user,
    jdbc_password=jdbc_password,
    source_catalog=source_catalog,
    source_schema=source_schema,
)

table_metadata = connector.extract_metadata()

classifier = TableClassifier(
    hot_row_threshold=hot_row_threshold,
    cold_days_threshold=cold_days_threshold,
)
scorer = ComplexityScorer()
generator = ManifestGenerator(classifier=classifier, scorer=scorer)

manifest = generator.assess(table_metadata)

print(f"[INFO] Manifest generated with {len(manifest)} entries")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Write to Unity Catalog and Export CSV

# COMMAND ----------

# --- Write to Unity Catalog ---

manifest_schema = StructType(
    [
        StructField("priority_rank", IntegerType(), False),
        StructField("catalog_name", StringType(), False),
        StructField("schema_name", StringType(), False),
        StructField("table_name", StringType(), False),
        StructField("table_type", StringType(), False),
        StructField("column_count", IntegerType(), False),
        StructField("row_count", LongType(), False),
        StructField("size_bytes", LongType(), False),
        StructField("last_modified", TimestampType(), True),
        StructField("temperature", StringType(), False),
        StructField("complexity_score", IntegerType(), False),
        StructField("complexity_reason", StringType(), False),
        StructField("foreign_key_count", IntegerType(), False),
        StructField("referenced_by_count", IntegerType(), False),
        StructField("special_type_count", IntegerType(), False),
    ]
)

rows = [
    (
        r.priority_rank,
        r.catalog_name,
        r.schema_name,
        r.table_name,
        r.table_type,
        r.column_count,
        r.row_count,
        r.size_bytes,
        r.last_modified,
        r.temperature,
        r.complexity_score,
        r.complexity_reason,
        r.foreign_key_count,
        r.referenced_by_count,
        r.special_type_count,
    )
    for r in manifest
]

manifest_df = spark.createDataFrame(rows, schema=manifest_schema)

uc_table = f"{target_catalog}.{target_schema}.migration_manifest"

# Ensure the target schema exists
spark.sql(f"CREATE CATALOG IF NOT EXISTS {target_catalog}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {target_catalog}.{target_schema}")

manifest_df.write.mode("overwrite").saveAsTable(uc_table)
print(f"[INFO] Manifest written to Unity Catalog table: {uc_table}")

# --- Export CSV ---

csv_path = f"/Volumes/{target_catalog}/{target_schema}/migration_exports"

try:
    dbutils.fs.mkdirs(csv_path)
except Exception:
    print(f"[WARN] Could not create volume path {csv_path}. Ensure the volume exists.")

csv_file = f"{csv_path}/migration_manifest.csv"
(
    manifest_df
    .coalesce(1)
    .write.mode("overwrite")
    .option("header", "true")
    .csv(f"{csv_path}/_tmp_manifest_csv")
)

# Move the single CSV part file to the final destination
try:
    part_files = dbutils.fs.ls(f"{csv_path}/_tmp_manifest_csv")
    csv_part = [f.path for f in part_files if f.path.endswith(".csv")][0]
    dbutils.fs.cp(csv_part, csv_file)
    dbutils.fs.rm(f"{csv_path}/_tmp_manifest_csv", recurse=True)
    print(f"[INFO] CSV exported to: {csv_file}")
except Exception as e:
    print(f"[WARN] CSV export encountered an issue: {e}")
    print(f"[INFO] CSV parts available at: {csv_path}/_tmp_manifest_csv/")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Summary Statistics

# COMMAND ----------

# --- Summary Statistics ---

total_tables = len(manifest)
hot_count = sum(1 for r in manifest if r.temperature == "hot")
warm_count = sum(1 for r in manifest if r.temperature == "warm")
cold_count = sum(1 for r in manifest if r.temperature == "cold")
view_count = sum(1 for r in manifest if r.table_type == "VIEW")
base_count = total_tables - view_count

total_rows = sum(r.row_count for r in manifest)
avg_complexity = (
    round(sum(r.complexity_score for r in manifest) / total_tables, 1)
    if total_tables > 0
    else 0
)
max_complexity = max((r.complexity_score for r in manifest), default=0)
complex_tables = sum(1 for r in manifest if r.complexity_score >= 50)

print("=" * 60)
print("  SCHEMA ASSESSMENT SUMMARY")
print("=" * 60)
print(f"  Source          : {source_type} / {source_catalog}.{source_schema}")
print(f"  Total objects   : {total_tables}")
print(f"    Base tables   : {base_count}")
print(f"    Views         : {view_count}")
print(f"  Total rows      : {total_rows:,}")
print("-" * 60)
print(f"  Temperature Distribution:")
print(f"    Hot            : {hot_count:>5}  (migrate first)")
print(f"    Warm           : {warm_count:>5}")
print(f"    Cold           : {cold_count:>5}  (archive candidates)")
print("-" * 60)
print(f"  Complexity:")
print(f"    Average score  : {avg_complexity}")
print(f"    Max score      : {max_complexity}")
print(f"    High (>=50)    : {complex_tables} tables")
print("-" * 60)
print(f"  Output:")
print(f"    UC table       : {uc_table}")
print(f"    CSV            : {csv_file}")
print("=" * 60)

# --- Display top-priority tables ---

print("\n  TOP 10 MIGRATION PRIORITIES:")
print(f"  {'Rank':<6} {'Table':<40} {'Temp':<6} {'Complexity':<12} {'Rows':>12}")
print("  " + "-" * 78)
for r in manifest[:10]:
    print(
        f"  {r.priority_rank:<6} {r.table_name:<40} {r.temperature:<6} "
        f"{r.complexity_score:<12} {r.row_count:>12,}"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10. Display Full Manifest

# COMMAND ----------

# --- Display Full Manifest ---

display(spark.table(uc_table).orderBy("priority_rank"))
