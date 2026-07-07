# Databricks notebook source

# MAGIC %md
# MAGIC # Component 2: SQL Transpilation Pipeline
# MAGIC **Databricks Data Warehouse Migration Starter Kit** | *Brickbuilder Accelerator by Blue Orange Digital*
# MAGIC
# MAGIC Transpile legacy SQL dialects to Databricks Spark SQL using Foundation Model APIs.
# MAGIC
# MAGIC | Source Dialect | Construct Coverage | Auto-Detect |
# MAGIC |---|---|---|
# MAGIC | **Teradata BTEQ** | DDL, DML, BTEQ commands, QUALIFY, SAMPLE | Yes |
# MAGIC | **Oracle PL/SQL** | Packages, procedures, cursors, MERGE, CONNECT BY | Yes |
# MAGIC | **Snowflake SQL** | VARIANT, FLATTEN, QUALIFY, CLONE, streams | Yes |
# MAGIC | **SQL Server T-SQL** | CTEs, CROSS APPLY, temp tables, MERGE, TRY/CATCH | Yes |
# MAGIC
# MAGIC | Confidence | Criteria | Action |
# MAGIC |---|---|---|
# MAGIC | **HIGH** | Standard DML/DDL, simple joins, common functions | Auto-accept |
# MAGIC | **MEDIUM** | Vendor-specific functions, complex subqueries | Flag for spot-check |
# MAGIC | **LOW** | Procedural logic, cursors, dynamic SQL, proprietary extensions | Human review queue |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

dbutils.widgets.dropdown("source_dialect", "auto", ["auto", "teradata", "oracle", "snowflake", "sqlserver"], "Source SQL Dialect")
dbutils.widgets.text("input_path", "/Volumes/migration/staging/sql_source", "Input Path (UC Volume or DBFS)")
dbutils.widgets.text("output_path", "/Volumes/migration/staging/sql_transpiled", "Output Path (UC Volume)")
dbutils.widgets.text("catalog", "migration", "Target Catalog")
dbutils.widgets.text("schema", "transpilation", "Target Schema")
dbutils.widgets.text("model_endpoint", "databricks-meta-llama-3-3-70b-instruct", "Foundation Model Endpoint")
dbutils.widgets.text("max_concurrency", "4", "Max Parallel Transpilations")

# COMMAND ----------

import json, os, re, time, traceback
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Optional

from databricks.sdk import WorkspaceClient
from pyspark.sql.types import FloatType, StringType, StructField, StructType, TimestampType

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Models

# COMMAND ----------

class Confidence(str, Enum):
    HIGH = "HIGH"
    MEDIUM = "MEDIUM"
    LOW = "LOW"

class SourceDialect(str, Enum):
    TERADATA = "teradata"
    ORACLE = "oracle"
    SNOWFLAKE = "snowflake"
    SQLSERVER = "sqlserver"
    UNKNOWN = "unknown"

@dataclass
class TranspilationRequest:
    """A single SQL file awaiting transpilation."""
    file_path: str
    source_sql: str
    dialect: SourceDialect
    file_size_bytes: int

@dataclass
class TranspilationResult:
    """Outcome of a single transpilation attempt."""
    request: TranspilationRequest
    transpiled_sql: str = ""
    confidence: Confidence = Confidence.LOW
    confidence_score: float = 0.0
    issues: list = field(default_factory=list)
    duration_seconds: float = 0.0
    error: Optional[str] = None
    model_endpoint: str = ""
    timestamp: str = field(default_factory=lambda: datetime.utcnow().isoformat())

# COMMAND ----------

# MAGIC %md
# MAGIC ## SQL Dialect Detection

# COMMAND ----------

# Weighted pattern sets: (regex, weight). Highest cumulative score wins (min threshold: 4).
_DIALECT_PATTERNS: dict[SourceDialect, list[tuple[re.Pattern, int]]] = {
    SourceDialect.TERADATA: [
        (re.compile(r"\bQUALIFY\b", re.I), 3), (re.compile(r"\bSAMPLE\s+\d+", re.I), 3),
        (re.compile(r"\b\.LOGON\b", re.I), 5), (re.compile(r"\b\.EXPORT\b", re.I), 5),
        (re.compile(r"\b\.QUIT\b", re.I), 4), (re.compile(r"\bCOLLECT\s+STAT", re.I), 4),
        (re.compile(r"\bSEL\b", re.I), 2), (re.compile(r"\bVOLATILE\s+TABLE\b", re.I), 4),
    ],
    SourceDialect.ORACLE: [
        (re.compile(r"\bCREATE\s+(OR\s+REPLACE\s+)?PACKAGE\b", re.I), 5),
        (re.compile(r"\bCONNECT\s+BY\b", re.I), 4), (re.compile(r"\bROWNUM\b", re.I), 3),
        (re.compile(r"\bNVL2?\(", re.I), 2), (re.compile(r"\bDBMS_\w+\.", re.I), 5),
        (re.compile(r"\bSYSDATE\b", re.I), 2), (re.compile(r"\bDECODE\s*\(", re.I), 3),
    ],
    SourceDialect.SNOWFLAKE: [
        (re.compile(r"\bVARIANT\b", re.I), 3), (re.compile(r"\bFLATTEN\s*\(", re.I), 4),
        (re.compile(r"\bCLONE\b", re.I), 3), (re.compile(r"\bILIKE\b", re.I), 2),
        (re.compile(r"\bOBJECT_CONSTRUCT\s*\(", re.I), 4),
        (re.compile(r"\bCREATE\s+(OR\s+REPLACE\s+)?STAGE\b", re.I), 5),
    ],
    SourceDialect.SQLSERVER: [
        (re.compile(r"\bCROSS\s+APPLY\b", re.I), 4), (re.compile(r"\bOUTER\s+APPLY\b", re.I), 4),
        (re.compile(r"#\w+", re.I), 3), (re.compile(r"\bISNULL\s*\(", re.I), 2),
        (re.compile(r"\bTOP\s+\d+", re.I), 3), (re.compile(r"\bBEGIN\s+TRY\b", re.I), 5),
        (re.compile(r"\bBEGIN\s+CATCH\b", re.I), 5), (re.compile(r"\bGO\s*$", re.I | re.M), 3),
    ],
}

_EXT_HINTS = {".bteq": SourceDialect.TERADATA, ".bt": SourceDialect.TERADATA,
              ".pls": SourceDialect.ORACLE, ".pkb": SourceDialect.ORACLE, ".pks": SourceDialect.ORACLE}

def detect_dialect(sql_content: str, file_path: str) -> SourceDialect:
    """Detect source SQL dialect from file extension and weighted syntax pattern matching."""
    ext = os.path.splitext(file_path)[1].lower()
    if ext in _EXT_HINTS:
        return _EXT_HINTS[ext]
    scores = {d: sum(w for r, w in pats if r.search(sql_content)) for d, pats in _DIALECT_PATTERNS.items()}
    best = max(scores, key=scores.get)
    return best if scores[best] >= 4 else SourceDialect.UNKNOWN

# COMMAND ----------

# MAGIC %md
# MAGIC ## Dialect-Specific System Prompts

# COMMAND ----------

_SYSTEM_PROMPT_BASE = """You are an expert SQL transpilation engine. Convert {dialect_name} SQL to Databricks Spark SQL.

RULES:
1. Output ONLY valid Spark SQL. No explanations, no markdown fences.
2. Preserve original query logic exactly. Do not optimize unless required for correctness.
3. Replace all vendor-specific functions and data types with Spark SQL equivalents.
4. If a construct has NO equivalent, add a SQL comment: -- REVIEW: <reason>
5. Preserve original table/column aliases.

OUTPUT FORMAT - return ONLY a JSON object:
{{"sql": "<transpiled spark sql>", "issues": ["<issue1>", ...]}}"""

_DIALECT_RULES: dict[SourceDialect, str] = {
    SourceDialect.TERADATA: """
TERADATA RULES:
- QUALIFY -> CTE with ROW_NUMBER/RANK window functions
- SAMPLE N -> ORDER BY rand() LIMIT N
- Remove BTEQ commands (.LOGON, .EXPORT, .QUIT, .LOGOFF, .RUN)
- SEL -> SELECT; VOLATILE TABLE -> CREATE OR REPLACE TEMPORARY VIEW
- COLLECT STATISTICS -> ANALYZE TABLE ... COMPUTE STATISTICS
- Date arithmetic (date + int) -> DATE_ADD; ZEROIFNULL -> COALESCE(expr, 0)
- NULLIFZERO -> NULLIF(expr, 0); TRIM(BOTH FROM x) -> TRIM(x)""",
    SourceDialect.ORACLE: """
ORACLE RULES:
- CONNECT BY / START WITH -> recursive CTEs
- ROWNUM -> ROW_NUMBER() OVER() in a CTE; NVL -> COALESCE
- NVL2(x,y,z) -> CASE WHEN x IS NOT NULL THEN y ELSE z END
- DECODE -> CASE WHEN; SYSDATE -> CURRENT_TIMESTAMP
- Remove FROM DUAL; MINUS -> EXCEPT; (+) joins -> explicit LEFT/RIGHT JOIN
- Sequences (seq.NEXTVAL) -> -- REVIEW comment
- PL/SQL blocks -> equivalent Spark SQL or notebook cells""",
    SourceDialect.SNOWFLAKE: """
SNOWFLAKE RULES:
- VARIANT access (col:field) -> col.field or GET_JSON_OBJECT
- FLATTEN -> EXPLODE or LATERAL VIEW EXPLODE; QUALIFY -> CTE with window functions
- ILIKE -> LOWER(col) LIKE LOWER(pattern); OBJECT_CONSTRUCT -> STRUCT or TO_JSON
- CLONE -> -- REVIEW comment; CREATE STAGE -> -- REVIEW: use UC volumes
- COPY INTO -> -- REVIEW: use Auto Loader; PARSE_JSON -> FROM_JSON with schema
- $1, $2 stage refs -> explicit column names""",
    SourceDialect.SQLSERVER: """
T-SQL RULES:
- CROSS APPLY -> LATERAL VIEW or correlated subquery
- OUTER APPLY -> LEFT JOIN LATERAL; #temp_table -> TEMPORARY VIEW
- ISNULL -> COALESCE; TOP N -> LIMIT N (move to end)
- DATEADD/DATEDIFF -> DATE_ADD/DATEDIFF; GETDATE() -> CURRENT_TIMESTAMP
- BEGIN TRY/CATCH -> -- REVIEW: error handling requires notebook logic
- GO -> split into separate statements; [column] -> `column`
- VARCHAR(MAX)/NVARCHAR -> STRING; IDENTITY -> GENERATED ALWAYS AS IDENTITY""",
}

_DIALECT_DISPLAY = {SourceDialect.TERADATA: "Teradata BTEQ", SourceDialect.ORACLE: "Oracle PL/SQL",
                    SourceDialect.SNOWFLAKE: "Snowflake SQL", SourceDialect.SQLSERVER: "SQL Server T-SQL"}

def build_system_prompt(dialect: SourceDialect) -> str:
    """Assemble full system prompt with base rules and dialect-specific guidance."""
    return _SYSTEM_PROMPT_BASE.format(dialect_name=_DIALECT_DISPLAY.get(dialect, dialect.value)) + _DIALECT_RULES.get(dialect, "")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Foundation Model API Client

# COMMAND ----------

_MAX_RETRIES = 3
_BACKOFF_BASE = 2.0

def _parse_model_response(raw_text: str) -> dict:
    """Extract JSON object from model response, handling code fences and preamble."""
    text = raw_text.strip()
    fence = re.search(r"```(?:json)?\s*(\{.*?\})\s*```", text, re.DOTALL)
    if fence:
        text = fence.group(1)
    else:
        brace = re.search(r"\{.*\}", text, re.DOTALL)
        if brace:
            text = brace.group(0)
    parsed = json.loads(text)
    if "sql" not in parsed:
        raise ValueError("Model response JSON missing required 'sql' key")
    parsed.setdefault("issues", [])
    return parsed

def transpile_sql(request: TranspilationRequest, workspace_client: WorkspaceClient, model_endpoint: str) -> TranspilationResult:
    """Transpile a single SQL file via Foundation Model API with retries and confidence scoring."""
    system_prompt = build_system_prompt(request.dialect)
    user_content = f"Transpile the following {request.dialect.value} SQL to Spark SQL:\n\n{request.source_sql}"
    start_time = time.time()
    last_error = None

    for attempt in range(_MAX_RETRIES):
        try:
            response = workspace_client.serving_endpoints.query(
                name=model_endpoint,
                messages=[{"role": "system", "content": system_prompt}, {"role": "user", "content": user_content}],
                max_tokens=4096, temperature=0.1,
            )
            parsed = _parse_model_response(response.choices[0].message.content)
            duration = time.time() - start_time
            result = TranspilationResult(
                request=request, transpiled_sql=parsed["sql"], issues=parsed.get("issues", []),
                duration_seconds=round(duration, 2), model_endpoint=model_endpoint,
            )
            result.confidence, result.confidence_score = score_confidence(
                request.source_sql, result.transpiled_sql, result.issues, request.dialect
            )
            return result
        except Exception as e:
            last_error = str(e)
            if attempt < _MAX_RETRIES - 1:
                wait = _BACKOFF_BASE ** (attempt + 1)
                print(f"  Attempt {attempt + 1} failed: {last_error}. Retrying in {wait}s...")
                time.sleep(wait)

    return TranspilationResult(
        request=request, error=f"All {_MAX_RETRIES} attempts failed. Last error: {last_error}",
        duration_seconds=round(time.time() - start_time, 2), model_endpoint=model_endpoint,
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Confidence Scorer

# COMMAND ----------

# Risky constructs: (regex, penalty, label)
_RISKY = [
    (re.compile(r"\bCURSOR\b", re.I), 0.15), (re.compile(r"\bEXECUTE\s+IMMEDIATE\b|\bEXEC\s*\(", re.I), 0.20),
    (re.compile(r"\bDBMS_\w+\.", re.I), 0.10), (re.compile(r"\bCONNECT\s+BY\b", re.I), 0.10),
    (re.compile(r"\bBEGIN\s+TRY\b", re.I), 0.10), (re.compile(r"\bMERGE\s+INTO\b", re.I), 0.05),
    (re.compile(r"\bCREATE\s+(OR\s+REPLACE\s+)?PROCEDURE\b", re.I), 0.15),
    (re.compile(r"\bCREATE\s+(OR\s+REPLACE\s+)?TRIGGER\b", re.I), 0.20),
    (re.compile(r"\bCREATE\s+(OR\s+REPLACE\s+)?PACKAGE\b", re.I), 0.15),
    (re.compile(r"\bGRANT\b|\bREVOKE\b", re.I), 0.05),
    (re.compile(r"\bOPENJSON\b|\bFOR\s+JSON\b|\bFOR\s+XML\b", re.I), 0.10),
]
# Safe constructs: (regex, bonus)
_SAFE = [
    (re.compile(r"\bSELECT\b", re.I), 0.05), (re.compile(r"\bINSERT\s+INTO\b", re.I), 0.05),
    (re.compile(r"\bCREATE\s+TABLE\b", re.I), 0.05), (re.compile(r"\bGROUP\s+BY\b", re.I), 0.03),
    (re.compile(r"\bWITH\b.*\bAS\b", re.I | re.DOTALL), 0.03),
]

def score_confidence(source_sql: str, transpiled_sql: str, issues: list[str], dialect: SourceDialect) -> tuple[Confidence, float]:
    """Score transpilation confidence (0.0-1.0) based on construct complexity and model-flagged issues."""
    score = 0.75
    for pat, penalty in _RISKY:
        if pat.search(source_sql):
            score -= penalty
    for pat, bonus in _SAFE:
        if pat.search(source_sql):
            score += bonus
    score -= len(issues) * 0.05
    score -= len(re.findall(r"--\s*REVIEW:", transpiled_sql)) * 0.08
    score = max(0.0, min(1.0, score))
    if score >= 0.80:
        return Confidence.HIGH, round(score, 3)
    elif score >= 0.55:
        return Confidence.MEDIUM, round(score, 3)
    return Confidence.LOW, round(score, 3)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Human Review Queue

# COMMAND ----------

_REVIEW_SCHEMA = StructType([
    StructField("file_path", StringType(), False), StructField("source_dialect", StringType(), False),
    StructField("source_sql", StringType(), False), StructField("transpiled_sql", StringType(), True),
    StructField("confidence", StringType(), False), StructField("confidence_score", FloatType(), False),
    StructField("issues", StringType(), True), StructField("review_status", StringType(), False),
    StructField("reviewer", StringType(), True), StructField("review_notes", StringType(), True),
    StructField("created_at", TimestampType(), False), StructField("model_endpoint", StringType(), False),
])

def write_review_queue(results: list[TranspilationResult], catalog: str, schema: str) -> int:
    """Write LOW confidence results to the human review Delta table for manual inspection."""
    review_items = [r for r in results if r.confidence == Confidence.LOW and r.error is None]
    if not review_items:
        print("No items require human review.")
        return 0
    table_name = f"{catalog}.{schema}.transpilation_review_queue"
    rows = [(r.request.file_path, r.request.dialect.value, r.request.source_sql[:65536],
             r.transpiled_sql[:65536], r.confidence.value, float(r.confidence_score),
             json.dumps(r.issues), "PENDING", None, None, datetime.utcnow(), r.model_endpoint)
            for r in review_items]
    spark.createDataFrame(rows, schema=_REVIEW_SCHEMA).write.format("delta").mode("append").saveAsTable(table_name)
    print(f"Wrote {len(rows)} item(s) to review queue: {table_name}")
    return len(rows)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Batch Processor

# COMMAND ----------

_SQL_EXTENSIONS = {".sql", ".bteq", ".bt", ".pls", ".pkb", ".pks", ".ddl", ".dml"}

def discover_sql_files(input_path: str) -> list[str]:
    """Recursively discover all SQL files under the given path."""
    sql_files = []
    for entry in dbutils.fs.ls(input_path):
        if entry.isDir():
            sql_files.extend(discover_sql_files(entry.path))
        elif os.path.splitext(entry.name)[1].lower() in _SQL_EXTENSIONS:
            sql_files.append(entry.path)
    return sorted(sql_files)

def read_sql_file(file_path: str) -> str:
    """Read SQL file contents, handling dbfs:/ and /Volumes/ path conventions."""
    local_path = file_path
    if local_path.startswith("dbfs:/"):
        local_path = "/" + local_path.replace("dbfs:/", "dbfs/")
    with open(local_path, "r", encoding="utf-8", errors="replace") as f:
        return f.read()

def write_transpiled_sql(result: TranspilationResult, output_path: str) -> str:
    """Write transpiled Spark SQL to the output volume with provenance header."""
    base_name = os.path.splitext(os.path.basename(result.request.file_path))[0]
    out_file = f"{output_path}/{base_name}_spark.sql"
    header = (f"-- Transpiled from {result.request.dialect.value} to Spark SQL\n"
              f"-- Source: {result.request.file_path}\n"
              f"-- Confidence: {result.confidence.value} ({result.confidence_score})\n"
              f"-- Transpiled at: {result.timestamp}\n"
              f"-- Model: {result.model_endpoint}\n")
    if result.issues:
        header += f"-- Issues: {'; '.join(result.issues)}\n"
    header += "--\n\n"
    local_out = out_file.replace("dbfs:/", "/dbfs/") if out_file.startswith("dbfs:/") else out_file
    os.makedirs(os.path.dirname(local_out), exist_ok=True)
    with open(local_out, "w", encoding="utf-8") as f:
        f.write(header + result.transpiled_sql)
    return out_file

# COMMAND ----------

_RESULTS_SCHEMA = StructType([
    StructField("file_path", StringType(), False), StructField("source_dialect", StringType(), False),
    StructField("confidence", StringType(), False), StructField("confidence_score", FloatType(), False),
    StructField("issues_count", StringType(), False), StructField("transpiled_path", StringType(), True),
    StructField("duration_seconds", FloatType(), False), StructField("error", StringType(), True),
    StructField("model_endpoint", StringType(), False), StructField("processed_at", TimestampType(), False),
])

def run_batch(input_path: str, output_path: str, catalog: str, schema: str,
              model_endpoint: str, source_dialect_override: str) -> list[TranspilationResult]:
    """Execute batch transpilation: discover files, detect dialects, transpile, and persist results."""
    print(f"{'=' * 70}\nSQL Transpilation Pipeline - Batch Run\n{'=' * 70}")
    print(f"  Input:   {input_path}\n  Output:  {output_path}")
    print(f"  Target:  {catalog}.{schema}\n  Model:   {model_endpoint}\n  Dialect: {source_dialect_override}")
    print(f"{'=' * 70}\n")

    spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog}")
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")

    print("Discovering SQL files...")
    sql_files = discover_sql_files(input_path)
    total = len(sql_files)
    print(f"Found {total} SQL file(s).\n")
    if total == 0:
        print("No SQL files found. Exiting.")
        return []

    w = WorkspaceClient()
    results: list[TranspilationResult] = []
    batch_start = time.time()

    for idx, fpath in enumerate(sql_files, 1):
        fname = os.path.basename(fpath)
        print(f"[{idx}/{total}] Processing: {fname}")
        try:
            source_sql = read_sql_file(fpath)
            fsize = len(source_sql.encode("utf-8"))
            if source_dialect_override == "auto":
                dialect = detect_dialect(source_sql, fpath)
                if dialect == SourceDialect.UNKNOWN:
                    print(f"  WARNING: Could not detect dialect. Skipping.")
                    results.append(TranspilationResult(
                        request=TranspilationRequest(fpath, source_sql, SourceDialect.UNKNOWN, fsize),
                        error="Dialect auto-detection failed. Specify dialect manually.",
                        model_endpoint=model_endpoint))
                    continue
                print(f"  Detected dialect: {dialect.value}")
            else:
                dialect = SourceDialect(source_dialect_override)

            request = TranspilationRequest(fpath, source_sql, dialect, fsize)
            result = transpile_sql(request, w, model_endpoint)
            results.append(result)
            if result.error:
                print(f"  ERROR: {result.error}")
            else:
                print(f"  Confidence: {result.confidence.value} ({result.confidence_score}) | "
                      f"Issues: {len(result.issues)} | Duration: {result.duration_seconds}s")
                out = write_transpiled_sql(result, output_path)
                print(f"  Output: {out}")
        except Exception as e:
            print(f"  FATAL ERROR: {e}")
            traceback.print_exc()
            results.append(TranspilationResult(
                request=TranspilationRequest(fpath, "", SourceDialect.UNKNOWN, 0),
                error=f"Unhandled exception: {e}", model_endpoint=model_endpoint))
        print()

    batch_duration = round(time.time() - batch_start, 2)

    # Persist results to Delta table
    results_table = f"{catalog}.{schema}.transpilation_results"
    rows = []
    for r in results:
        t_path = None
        if r.error is None:
            t_path = f"{output_path}/{os.path.splitext(os.path.basename(r.request.file_path))[0]}_spark.sql"
        rows.append((r.request.file_path, r.request.dialect.value, r.confidence.value,
                      float(r.confidence_score), str(len(r.issues)), t_path,
                      float(r.duration_seconds), r.error, r.model_endpoint, datetime.utcnow()))
    spark.createDataFrame(rows, schema=_RESULTS_SCHEMA).write.format("delta").mode("append").saveAsTable(results_table)
    print(f"Results written to: {results_table}")

    review_count = write_review_queue(results, catalog, schema)

    print(f"\n{'=' * 70}\nBATCH COMPLETE\n{'=' * 70}")
    ok = sum(1 for r in results if r.error is None)
    print(f"  Total: {total} | Success: {ok} | Failed: {total - ok}")
    print(f"  HIGH: {sum(1 for r in results if r.confidence == Confidence.HIGH)} | "
          f"MEDIUM: {sum(1 for r in results if r.confidence == Confidence.MEDIUM)} | "
          f"LOW: {sum(1 for r in results if r.confidence == Confidence.LOW)}")
    print(f"  Review queued: {review_count} | Duration: {batch_duration}s\n{'=' * 70}")
    return results

# COMMAND ----------

# MAGIC %md
# MAGIC ## Execute Transpilation Pipeline

# COMMAND ----------

source_dialect = dbutils.widgets.get("source_dialect")
input_path = dbutils.widgets.get("input_path")
output_path = dbutils.widgets.get("output_path")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
model_endpoint = dbutils.widgets.get("model_endpoint")

results = run_batch(input_path, output_path, catalog, schema, model_endpoint, source_dialect)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Results Summary Dashboard

# COMMAND ----------

if results:
    catalog = dbutils.widgets.get("catalog")
    schema = dbutils.widgets.get("schema")

    print("Transpilation Results by Confidence Level:\n")
    display(spark.sql(f"""
        SELECT confidence, COUNT(*) AS file_count, ROUND(AVG(confidence_score), 3) AS avg_score,
               ROUND(AVG(duration_seconds), 2) AS avg_duration_s,
               SUM(CASE WHEN error IS NOT NULL THEN 1 ELSE 0 END) AS error_count
        FROM {catalog}.{schema}.transpilation_results
        WHERE processed_at >= CURRENT_DATE()
        GROUP BY confidence
        ORDER BY CASE confidence WHEN 'HIGH' THEN 1 WHEN 'MEDIUM' THEN 2 WHEN 'LOW' THEN 3 ELSE 4 END
    """))

    print("\nDialect Distribution:\n")
    display(spark.sql(f"""
        SELECT source_dialect, confidence, COUNT(*) AS file_count
        FROM {catalog}.{schema}.transpilation_results
        WHERE processed_at >= CURRENT_DATE()
        GROUP BY source_dialect, confidence ORDER BY source_dialect, confidence
    """))

    review_table = f"{catalog}.{schema}.transpilation_review_queue"
    try:
        review_df = spark.sql(f"""
            SELECT file_path, source_dialect, confidence_score, issues, review_status
            FROM {review_table} WHERE review_status = 'PENDING'
            ORDER BY confidence_score ASC LIMIT 20
        """)
        cnt = review_df.count()
        if cnt > 0:
            print(f"\nPending Human Reviews ({cnt} items):\n")
            display(review_df)
        else:
            print("\nNo items pending human review.")
    except Exception:
        print("\nReview queue table not yet created (no LOW confidence results).")
else:
    print("No files were processed. Check the input path configuration.")
