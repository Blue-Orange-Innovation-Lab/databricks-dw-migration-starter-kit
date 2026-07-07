# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # UC Permission Mapper — Governance Mapping (Component 4)
# MAGIC
# MAGIC **Databricks DW Migration Starter Kit** | Blue Orange Digital
# MAGIC
# MAGIC Maps source DW permissions/roles to Unity Catalog grants.  Supports
# MAGIC Teradata, Snowflake, and Oracle.  Outputs executable GRANT SQL and records
# MAGIC source-to-target permission lineage in a Delta table.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Configuration

# COMMAND ----------

dbutils.widgets.dropdown("source_type", "teradata", ["teradata", "snowflake", "oracle"], "Source System")
dbutils.widgets.text("catalog", "migration_catalog", "Target UC Catalog")
dbutils.widgets.text("schema", "governance", "Target UC Schema")
dbutils.widgets.dropdown("dry_run", "true", ["true", "false"], "Dry Run")
dbutils.widgets.text("jdbc_url", "", "Source JDBC URL")
dbutils.widgets.text("jdbc_user", "", "Source JDBC User")
dbutils.widgets.text("jdbc_password_secret", "", "Secret Scope/Key (scope/key)")
dbutils.widgets.text("output_path", "/tmp/uc_grants.sql", "SQL Output Path")

source_type = dbutils.widgets.get("source_type")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
dry_run = dbutils.widgets.get("dry_run").lower() == "true"
jdbc_url = dbutils.widgets.get("jdbc_url")
jdbc_user = dbutils.widgets.get("jdbc_user")
jdbc_password_secret = dbutils.widgets.get("jdbc_password_secret")
output_path = dbutils.widgets.get("output_path")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Data Structures

# COMMAND ----------

from dataclasses import dataclass, field, asdict
from typing import List, Optional, Dict
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, BooleanType

spark = SparkSession.builder.getOrCreate()


@dataclass
class PermissionMapping:
    """Single source-to-target permission mapping record."""
    source_system: str
    source_principal: str
    source_principal_type: str
    source_privilege: str
    source_object: str
    source_object_type: str
    target_principal: str
    target_principal_type: str
    target_privilege: str
    target_object: str
    target_object_type: str
    grant_sql: str
    mapped_at: datetime = field(default_factory=datetime.utcnow)
    is_applied: bool = False
    notes: Optional[str] = None


MAPPING_SCHEMA = StructType([
    StructField("source_system", StringType()), StructField("source_principal", StringType()),
    StructField("source_principal_type", StringType()), StructField("source_privilege", StringType()),
    StructField("source_object", StringType()), StructField("source_object_type", StringType()),
    StructField("target_principal", StringType()), StructField("target_principal_type", StringType()),
    StructField("target_privilege", StringType()), StructField("target_object", StringType()),
    StructField("target_object_type", StringType()), StructField("grant_sql", StringType()),
    StructField("mapped_at", TimestampType()), StructField("is_applied", BooleanType()),
    StructField("notes", StringType(), True),
])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. JDBC Helper

# COMMAND ----------

def _resolve_password(secret_ref: str) -> str:
    scope, key = secret_ref.split("/", 1)
    return dbutils.secrets.get(scope=scope.strip(), key=key.strip())


def _jdbc_query(query: str):
    return (spark.read.format("jdbc")
            .option("url", jdbc_url).option("user", jdbc_user)
            .option("password", _resolve_password(jdbc_password_secret))
            .option("query", query).load())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Source Permission Extractors

# COMMAND ----------

def extract_teradata_permissions() -> List[dict]:
    """Extract roles, profiles, and grants from Teradata DBC views."""
    records: List[dict] = []
    for row in _jdbc_query("SELECT RoleName, Grantee, GranteeKind FROM DBC.RoleMembers").collect():
        records.append({"principal": row["RoleName"], "principal_type": "role",
                        "privilege": "ROLE_MEMBERSHIP", "object_name": row["Grantee"], "object_type": "user"})
    for row in _jdbc_query(
        "SELECT UserName, AccessRight, DatabaseName, TableName FROM DBC.AllRightsV WHERE TableName IS NOT NULL"
    ).collect():
        records.append({"principal": row["UserName"], "principal_type": "user",
                        "privilege": row["AccessRight"].strip(),
                        "object_name": f"{row['DatabaseName']}.{row['TableName']}", "object_type": "table"})
    return records


def extract_snowflake_permissions() -> List[dict]:
    """Extract role hierarchy and object grants from Snowflake ACCOUNT_USAGE."""
    records: List[dict] = []
    for row in _jdbc_query(
        "SELECT GRANTEE_NAME, PRIVILEGE_TYPE, TABLE_CATALOG, TABLE_SCHEMA, TABLE_NAME, GRANTED_ON "
        "FROM SNOWFLAKE.ACCOUNT_USAGE.GRANTS_TO_ROLES WHERE DELETED_ON IS NULL"
    ).collect():
        parts = [p for p in [row["TABLE_CATALOG"], row["TABLE_SCHEMA"], row["TABLE_NAME"]] if p]
        records.append({"principal": row["GRANTEE_NAME"], "principal_type": "role",
                        "privilege": row["PRIVILEGE_TYPE"],
                        "object_name": ".".join(parts), "object_type": row["GRANTED_ON"].lower()})
    return records


def extract_oracle_permissions() -> List[dict]:
    """Extract schema and object grants from Oracle DBA views."""
    records: List[dict] = []
    for row in _jdbc_query(
        "SELECT GRANTEE, PRIVILEGE, OWNER, TABLE_NAME FROM DBA_TAB_PRIVS "
        "WHERE GRANTEE NOT IN ('SYS','SYSTEM','PUBLIC')"
    ).collect():
        records.append({"principal": row["GRANTEE"], "principal_type": "user",
                        "privilege": row["PRIVILEGE"],
                        "object_name": f"{row['OWNER']}.{row['TABLE_NAME']}", "object_type": "table"})
    for row in _jdbc_query(
        "SELECT GRANTEE, GRANTED_ROLE FROM DBA_ROLE_PRIVS WHERE GRANTEE NOT IN ('SYS','SYSTEM')"
    ).collect():
        records.append({"principal": row["GRANTEE"], "principal_type": "user",
                        "privilege": "ROLE_GRANT", "object_name": row["GRANTED_ROLE"], "object_type": "role"})
    return records


EXTRACTORS = {"teradata": extract_teradata_permissions, "snowflake": extract_snowflake_permissions,
              "oracle": extract_oracle_permissions}

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Privilege Mapping Rules

# COMMAND ----------

PRIVILEGE_MAPS: Dict[str, Dict[str, str]] = {
    "teradata":  {"R": "SELECT", "SR": "SELECT", "I": "MODIFY", "U": "MODIFY", "D": "MODIFY",
                  "CT": "CREATE", "E": "EXECUTE", "ROLE_MEMBERSHIP": "USAGE", "PROFILE_ASSIGNMENT": "USAGE"},
    "snowflake": {"SELECT": "SELECT", "INSERT": "MODIFY", "UPDATE": "MODIFY", "DELETE": "MODIFY",
                  "USAGE": "USAGE", "OWNERSHIP": "ALL PRIVILEGES", "CREATE TABLE": "CREATE", "CREATE VIEW": "CREATE"},
    "oracle":    {"SELECT": "SELECT", "INSERT": "MODIFY", "UPDATE": "MODIFY", "DELETE": "MODIFY",
                  "EXECUTE": "EXECUTE", "ROLE_GRANT": "USAGE", "CREATE SESSION": "USAGE"},
}


def map_privilege(src_type: str, src_priv: str) -> tuple:
    uc = PRIVILEGE_MAPS.get(src_type, {}).get(src_priv.strip().upper())
    return (uc, None) if uc else ("SELECT", f"NEEDS_REVIEW: unmapped '{src_priv}'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. UC Grant Generator

# COMMAND ----------

def build_mappings(source_records: List[dict]) -> List[PermissionMapping]:
    """Convert source permission records into UC PermissionMapping objects."""
    mappings: List[PermissionMapping] = []
    for rec in source_records:
        uc_priv, note = map_privilege(source_type, rec["privilege"])
        tbl = rec["object_name"].split(".")[-1].lower()
        uc_obj = f"{catalog}.{schema}.{tbl}"
        uc_name = f"grp_{rec['principal'].lower()}" if rec["principal_type"] in ("role", "profile") else rec["principal"].lower()
        uc_ptype = "GROUP" if rec["principal_type"] in ("role", "profile") else "USER"
        grant = f"GRANT {uc_priv} ON TABLE {uc_obj} TO `{uc_name}`;"
        mappings.append(PermissionMapping(
            source_system=source_type, source_principal=rec["principal"],
            source_principal_type=rec["principal_type"], source_privilege=rec["privilege"],
            source_object=rec["object_name"], source_object_type=rec["object_type"],
            target_principal=uc_name, target_principal_type=uc_ptype,
            target_privilege=uc_priv, target_object=uc_obj, target_object_type="TABLE",
            grant_sql=grant, notes=note))
    return mappings

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Lineage Recorder

# COMMAND ----------

def record_mappings_to_delta(mappings: List[PermissionMapping]) -> int:
    """Persist permission mappings to Delta for lineage tracking."""
    table_name = f"{catalog}.{schema}.permission_mappings"
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog}")
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
    df = spark.createDataFrame([asdict(m) for m in mappings], schema=MAPPING_SCHEMA)
    df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(table_name)
    print(f"[lineage] {len(mappings)} rows appended to {table_name}")
    return len(mappings)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. SQL File Writer

# COMMAND ----------

def write_grant_sql(mappings: List[PermissionMapping], path: str) -> None:
    header = f"-- UC Grants | {source_type} | {datetime.utcnow().isoformat()}Z | {len(mappings)} statements\n\n"
    body = "\n".join(m.grant_sql for m in mappings if not (m.notes and "NEEDS_REVIEW" in m.notes))
    review = [m for m in mappings if m.notes and "NEEDS_REVIEW" in m.notes]
    if review:
        body += "\n\n-- *** NEEDS MANUAL REVIEW ***\n" + "\n".join(f"-- {m.notes}\n-- {m.grant_sql}" for m in review)
    dbutils.fs.put(path, header + body, overwrite=True)
    print(f"[output] SQL written to {path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Orchestration

# COMMAND ----------

extractor = EXTRACTORS.get(source_type)
if not extractor:
    raise ValueError(f"Unsupported source_type: {source_type}")

print(f"[extract] Pulling permissions from {source_type} ...")
source_records = extractor()
print(f"[extract] {len(source_records)} permission records retrieved")

mappings = build_mappings(source_records)
review_count = sum(1 for m in mappings if m.notes and "NEEDS_REVIEW" in m.notes)

write_grant_sql(mappings, output_path)
record_mappings_to_delta(mappings)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10. Execute or Dry-Run

# COMMAND ----------

if dry_run:
    print(f"[dry-run] No grants executed. Review SQL at: {output_path}")
else:
    applied, errors = 0, []
    for m in mappings:
        if m.notes and "NEEDS_REVIEW" in m.notes:
            continue
        try:
            spark.sql(m.grant_sql)
            m.is_applied = True
            applied += 1
        except Exception as exc:
            errors.append(str(exc))
    print(f"[execute] Applied {applied}/{len(mappings)} grants. Errors: {len(errors)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 11. Summary

# COMMAND ----------

print("\n" + "=" * 60)
print("  UC Permission Mapper — Summary")
print("=" * 60)
print(f"  Source system      : {source_type}")
print(f"  Permissions found  : {len(source_records)}")
print(f"  Mappings generated : {len(mappings)}")
print(f"  Needs review       : {review_count}")
print(f"  SQL file           : {output_path}")
print(f"  Lineage table      : {catalog}.{schema}.permission_mappings")
print(f"  Dry run            : {dry_run}")
print("=" * 60)
