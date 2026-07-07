[![MIT License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Databricks Asset Bundle](https://img.shields.io/badge/Databricks-Asset%20Bundle-FF3621?logo=databricks&logoColor=white)](https://docs.databricks.com/dev-tools/bundles/)
[![Brickbuilder Accelerator](https://img.shields.io/badge/Brickbuilder-Accelerator-orange)](https://www.databricks.com/solutions/accelerators)

---

# Data Warehouse Migration Starter Kit

**Migrate your data warehouse to Databricks in 30 days.**

A [Brickbuilder Accelerator](https://www.databricks.com/solutions/accelerators) by [Blue Orange Digital](https://www.blueorangedigital.com/) -- production-ready notebooks, validation harnesses, and governance tooling for migrating Teradata, Snowflake, Oracle, and SQL Server workloads to Databricks Lakehouse with Unity Catalog.

---

## What's Included

This kit provides six integrated components that cover the entire migration lifecycle:

| # | Component | Path | Description |
|---|-----------|------|-------------|
| 1 | **Schema Assessment** | `assessment/schema_assessment.py` | Connects to your source DW via JDBC, inventories all schemas/tables/views/procedures, profiles row counts and complexity, and produces a migration manifest in Unity Catalog. |
| 2 | **SQL Transpiler** | `transpilation/sql_transpiler.py` | LLM-assisted SQL conversion using the Foundation Model API. Batch-processes the migration manifest, scores transpilation confidence, and queues low-confidence items for human review. |
| 3 | **Validation Harness** | `validation/validation_harness.py` | Automated data integrity verification: row counts, column-level checksums, and statistical distribution comparisons between source and target. Includes `conftest.py` for CI/CD integration. |
| 4 | **UC Permission Mapper** | `governance/uc_permission_mapper.py` | Maps source DW roles and privileges to Unity Catalog grants. Supports dry-run mode, generates GRANT statements, and applies data classification tags from a configurable YAML schema. |
| 5 | **Incremental Sync** | `lakeflow_bridge/incremental_sync.py` | Lakeflow DLT pipelines for CDC-based incremental synchronization during the cutover window. Supports parallel operations and controlled traffic switchover. |
| 6 | **Migration Runbook** | `runbook/migration_runbook.md` | Comprehensive 30-day migration playbook with phase-by-phase instructions, exit criteria, troubleshooting guides, and platform compatibility matrices. |

---

## Architecture Overview

```
                        Data Warehouse Migration Pipeline
  
  +-----------------+     +----------------+     +------------------+
  |                 |     |                |     |                  |
  |   Source DW     |---->|   Assessment   |---->|  Transpilation   |
  |                 |     |                |     |                  |
  |  - Teradata     |     |  - Schema      |     |  - LLM-assisted  |
  |  - Snowflake    |     |    discovery   |     |    SQL conversion|
  |  - Oracle       |     |  - Profiling   |     |  - Confidence    |
  |  - SQL Server   |     |  - Manifest    |     |    scoring       |
  |                 |     |                |     |                  |
  +-----------------+     +----------------+     +------------------+
                                                         |
                                                         v
  +-----------------+     +----------------+     +------------------+
  |                 |     |                |     |                  |
  |   Databricks    |<----|   Cutover      |<----|   Validation     |
  |   Lakehouse     |     |                |     |                  |
  |                 |     |  - Lakeflow    |     |  - Row counts    |
  |  - Unity Catalog|     |    DLT sync   |     |  - Checksums     |
  |  - Delta Lake   |     |  - Parallel    |     |  - Distribution  |
  |  - SQL Analytics|     |    operations  |     |    analysis      |
  |                 |     |  - Switchover  |     |  - CI/CD gates   |
  +-----------------+     +----------------+     +------------------+
                                 ^
                                 |
                          +----------------+
                          |                |
                          |   Governance   |
                          |                |
                          |  - Permission  |
                          |    mapping     |
                          |  - Tagging     |
                          |  - Lineage     |
                          |                |
                          +----------------+
```

---

## Quick Start

### 1. Clone the repository

```bash
git clone https://github.com/BlueOrangeDigital/databricks-dw-migration-starter-kit.git
cd databricks-dw-migration-starter-kit
```

### 2. Configure your environment

Copy and edit the bundle variables for your target environment:

```bash
# Install the Databricks CLI if you haven't already
pip install databricks-cli

# Authenticate to your workspace
databricks configure --token

# Review and edit databricks.yml with your settings
# At minimum, set:
#   - source_jdbc_url
#   - source_type
#   - warehouse_id
#   - notification_email
```

### 3. Deploy the bundle

```bash
# Validate the bundle configuration
databricks bundle validate

# Deploy to your dev environment
databricks bundle deploy --target dev
```

### 4. Run the assessment

```bash
# Execute the schema assessment job
databricks bundle run dw_assessment --target dev
```

Review the migration manifest in your Unity Catalog:

```sql
SELECT object_name, object_type, row_count, complexity_score, migration_tier
FROM dev_migration.dw_migration.migration_manifest
ORDER BY migration_tier, complexity_score DESC;
```

### 5. Transpile and validate

```bash
# Run SQL transpilation against the manifest
databricks bundle run dw_transpilation --target dev

# Run the validation harness
databricks bundle run dw_validation --target dev
```

### 6. Apply governance and cut over

```bash
# Map permissions (dry-run first)
databricks bundle run dw_governance --target dev

# Deploy incremental sync pipelines
databricks bundle run dw_incremental_sync --target dev
```

For detailed phase-by-phase instructions, see the [Migration Runbook](runbook/migration_runbook.md).

---

## Directory Structure

```
databricks-dw-migration-starter-kit/
|
+-- databricks.yml                 # Databricks Asset Bundle configuration
+-- README.md                      # This file
+-- LICENSE                        # MIT License
|
+-- assessment/
|   +-- schema_assessment.py       # Source DW schema discovery and profiling
|
+-- transpilation/
|   +-- sql_transpiler.py          # LLM-assisted SQL transpilation engine
|
+-- validation/
|   +-- validation_harness.py      # Row count, checksum, and distribution validation
|   +-- conftest.py                # CI/CD integration for validation tests
|
+-- governance/
|   +-- uc_permission_mapper.py    # Permission mapping and UC grant generation
|   +-- tagging_schema.yml         # Data classification tag definitions
|
+-- lakeflow_bridge/
|   +-- incremental_sync.py        # Lakeflow DLT pipelines for CDC sync
|
+-- runbook/
    +-- migration_runbook.md       # 30-day migration playbook
```

---

## Supported Source Platforms

| Platform | Version | Status | Notes |
|----------|---------|--------|-------|
| **Teradata** | 16.20+ | GA | Full support including QUALIFY, SET tables, BTEQ |
| **Snowflake** | All versions | GA | Full support including VARIANT, FLATTEN, Streams |
| **Oracle** | 12c+ | GA | Full support including PL/SQL, CONNECT BY, GTTs |
| **SQL Server** | 2016+ | GA | Full support including T-SQL, CTEs, CROSS APPLY |
| **Hadoop/Hive** | 2.x / 3.x | Phase 2 | Planned for next release |
| **SAS** | 9.4+ | Phase 2 | Planned for next release |

### Platform-Specific SQL Construct Support

The transpiler handles the following platform-specific constructs:

- **Teradata:** QUALIFY, SAMPLE, NORMALIZE, SET/MULTISET tables, VOLATILE tables, MERGE with full DML
- **Snowflake:** VARIANT/OBJECT/ARRAY access, FLATTEN, LATERAL, Streams and Tasks, JavaScript UDFs
- **Oracle:** CONNECT BY / START WITH, ROWNUM, PL/SQL packages, Global Temporary Tables, DECODE
- **SQL Server:** CROSS/OUTER APPLY, TOP with PERCENT, IDENTITY columns, # temp tables, PIVOT/UNPIVOT

---

## Prerequisites

| Requirement | Details |
|-------------|---------|
| **Databricks Workspace** | Premium or Enterprise tier with Unity Catalog enabled |
| **Unity Catalog** | Metastore attached to workspace; catalog/schema creation privileges |
| **Foundation Model API** | Model Serving endpoint provisioned (DBRX Instruct, Llama 3, or Mixtral) |
| **JDBC Drivers** | Appropriate driver for your source platform installed on the cluster |
| **Databricks CLI** | v0.200+ with bundle support |
| **Service Principal** | Required for staging and production deployments |
| **Network Access** | JDBC connectivity from Databricks compute to source DW (Private Link, VPN, or firewall rules) |

### Cluster Configuration

The assessment and transpilation notebooks require a cluster with:

- Databricks Runtime 14.3 LTS or later
- JDBC driver libraries installed via cluster init scripts or library management
- Network access to the source data warehouse
- At minimum, 4 cores and 16 GB RAM (scale up for large inventories)

### Unity Catalog Setup

Before running the kit, ensure the following Unity Catalog objects exist:

```sql
-- Create the target catalog (or use an existing one)
CREATE CATALOG IF NOT EXISTS dev_migration;

-- Create the migration schema
CREATE SCHEMA IF NOT EXISTS dev_migration.dw_migration;

-- Grant necessary permissions
GRANT USE CATALOG ON CATALOG dev_migration TO `data-engineers`;
GRANT USE SCHEMA ON SCHEMA dev_migration.dw_migration TO `data-engineers`;
GRANT CREATE TABLE ON SCHEMA dev_migration.dw_migration TO `data-engineers`;
```

---

## Technology Stack

| Technology | Purpose |
|------------|---------|
| **Databricks Asset Bundles** | Infrastructure-as-code deployment and environment management |
| **Unity Catalog** | Data governance, access control, lineage, and tagging |
| **Delta Lake** | Target storage format with ACID transactions and time travel |
| **Lakeflow (DLT)** | Declarative data pipelines for incremental synchronization |
| **Foundation Model API** | LLM-powered SQL transpilation via Model Serving |
| **Databricks SQL** | Validation query execution and reporting |
| **PySpark** | Data processing, profiling, and checksum computation |
| **Zod-style Validation** | Schema validation for configuration and pipeline parameters |

---

## Deployment Targets

The bundle supports three deployment targets:

| Target | Catalog | Service Principal | Use Case |
|--------|---------|-------------------|----------|
| `dev` | `dev_migration` | Current user | Development and testing |
| `staging` | `staging_migration` | Current user | Pre-production validation |
| `prod` | `prod_migration` | `dw-migration-sp` | Production migration |

```bash
# Deploy to a specific target
databricks bundle deploy --target staging

# Run a job in a specific target
databricks bundle run dw_validation --target staging

# Destroy resources in a target (use with caution)
databricks bundle destroy --target dev
```

---

## Portfolio Integration

This kit is part of the Blue Orange Digital Brickbuilder Accelerator portfolio. It integrates with companion kits for end-to-end Databricks platform adoption:

| Kit | Description | Integration Point |
|-----|-------------|-------------------|
| **Lakeflow Starter Kit** | Production DLT pipeline templates | Incremental sync pipelines extend Lakeflow patterns |
| **Unity Catalog Governance Kit** | UC policy and access control framework | Permission mapper follows UC governance conventions |
| **MLOps Starter Kit** | ML model lifecycle management | Migrated feature tables feed ML pipelines |
| **Data Quality Kit** | DQ monitoring and alerting | Validation harness outputs feed DQ dashboards |
| **Cost Optimization Kit** | Cluster and warehouse cost management | Post-migration cost comparison and optimization |

---

## Configuration Reference

### Bundle Variables

| Variable | Required | Default | Description |
|----------|----------|---------|-------------|
| `catalog` | No | `main` | Unity Catalog target catalog |
| `schema` | No | `dw_migration` | Unity Catalog target schema |
| `warehouse_id` | Yes | -- | SQL warehouse ID for validation |
| `source_jdbc_url` | Yes | -- | JDBC connection string for source DW |
| `source_type` | No | `teradata` | Source platform identifier |
| `model_endpoint` | No | `databricks-dbrx-instruct` | Foundation Model API endpoint |
| `notification_email` | Yes | -- | Alert notification recipient |

### Environment Variables

The following environment variables can override bundle variables:

```bash
export DATABRICKS_HOST="https://your-workspace.cloud.databricks.com"
export DATABRICKS_TOKEN="your-access-token"
```

---

## Troubleshooting

For detailed troubleshooting guidance, see the [Migration Runbook](runbook/migration_runbook.md#troubleshooting).

Common quick fixes:

- **Bundle validation fails:** Ensure all required variables are set in `databricks.yml` or via CLI overrides.
- **JDBC connection fails:** Verify network connectivity from the Databricks cluster to your source DW. Check firewall rules and driver installation.
- **Low transpilation confidence:** Review the SQL construct compatibility matrix in the runbook appendix. Some constructs require manual remediation.
- **Validation mismatches:** Check for timezone differences, in-flight transactions, or floating-point precision issues. Use synchronized snapshots for accurate comparisons.

---

## Contributing

We welcome contributions to the Data Warehouse Migration Starter Kit. To contribute:

1. Fork the repository.
2. Create a feature branch (`feat/your-feature-name`).
3. Write tests for new functionality.
4. Ensure all existing tests pass.
5. Submit a pull request with a clear description of changes.

### Development Guidelines

- Follow the existing notebook structure and parameter conventions.
- Add new source platform support by implementing the platform adapter interface in the assessment and transpilation modules.
- Update the migration runbook appendix when adding platform support.
- Test against real source systems when possible; mock JDBC connections for unit tests.

---

## License

This project is licensed under the MIT License. See [LICENSE](LICENSE) for details.

---

## About

Built by [Blue Orange Digital](https://www.blueorangedigital.com/) as a [Brickbuilder Accelerator](https://www.databricks.com/solutions/accelerators) for the Databricks ecosystem. Blue Orange Digital is a data engineering and analytics consultancy specializing in large-scale data platform migrations.

For questions, support, or custom migration engagements, contact [accelerators@blueorangedigital.com](mailto:accelerators@blueorangedigital.com).
