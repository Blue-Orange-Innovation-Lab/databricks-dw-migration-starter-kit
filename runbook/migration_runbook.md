# Data Warehouse Migration Runbook

## Overview

This runbook provides a structured 30-day methodology for migrating an existing data warehouse to Databricks Lakehouse. It covers six phases: Assess, Transpile, Validate, Govern, Cutover, and Stabilize. Each phase includes specific notebook references, expected outputs, decision gates, and rollback procedures.

The methodology is platform-agnostic on the source side (Teradata, Snowflake, Oracle, SQL Server) and targets Databricks with Unity Catalog as the governance layer.

**Timeline Summary:**

| Phase | Days | Objective |
|-------|------|-----------|
| Assess | 1-5 | Inventory, classify, and estimate migration scope |
| Transpile | 6-12 | Convert source SQL to Databricks SQL / PySpark |
| Validate | 13-18 | Verify data integrity between source and target |
| Govern | 19-22 | Map permissions, apply tags, establish lineage |
| Cutover | 23-28 | Deploy incremental sync, parallel run, switchover |
| Stabilize | 29-30 | Monitor, tune, document, and archive |

---

## Prerequisites

Before beginning the migration, ensure the following are in place:

- **Databricks workspace** with Unity Catalog enabled and a metastore attached
- **JDBC connectivity** to the source data warehouse (firewall rules, VPN, or Private Link configured)
- **Foundation Model API endpoint** provisioned for SQL transpilation (DBRX, Llama, or Mixtral via Model Serving)
- **Service principal** created for production deployment with appropriate Unity Catalog privileges
- **Source DW credentials** with read-only access to metadata catalogs and data tables
- **Databricks SQL warehouse** provisioned for validation queries
- **Notification channel** configured (email or Slack webhook) for pipeline alerts
- **Git repository** cloned with this starter kit installed and `databricks.yml` configured

---

## Phase 1: Assess (Days 1-5)

**Objective:** Build a complete inventory of the source data warehouse, classify objects by migration priority, and produce a realistic effort estimate.

### Day 1-2: Schema Discovery

1. Open the `assessment/schema_assessment.py` notebook in your Databricks workspace.
2. Configure the source connection parameters:
   - `SOURCE_JDBC_URL` - JDBC connection string for the source DW
   - `SOURCE_TYPE` - One of: `teradata`, `snowflake`, `oracle`, `sqlserver`
   - `TARGET_CATALOG` - Unity Catalog destination catalog name
   - `TARGET_SCHEMA` - Unity Catalog destination schema name
3. Run the notebook end-to-end. It will:
   - Connect to the source metadata catalog
   - Extract all schemas, tables, views, stored procedures, and functions
   - Profile row counts, column counts, data types, and estimated storage
   - Write results to `{TARGET_CATALOG}.{TARGET_SCHEMA}.migration_manifest`

### Day 2-3: Migration Manifest Review

Review the migration manifest table. Key columns to evaluate:

| Column | Description |
|--------|-------------|
| `object_name` | Fully qualified source object name |
| `object_type` | TABLE, VIEW, STORED_PROCEDURE, FUNCTION, MACRO |
| `row_count` | Estimated row count from source statistics |
| `column_count` | Number of columns |
| `complexity_score` | Computed complexity (1-10 scale) |
| `migration_tier` | HOT, WARM, or COLD classification |

### Day 3-4: Table Classification

Classify every table into one of three tiers:

- **HOT** - Business-critical tables accessed daily. Migrate first. Require full validation.
- **WARM** - Regularly used tables with moderate access patterns. Migrate second. Sample validation acceptable.
- **COLD** - Archive or rarely accessed tables. Migrate last or defer. Minimal validation.

Update the manifest with manual overrides where automated classification is insufficient:

```sql
UPDATE migration_manifest
SET migration_tier = 'HOT', notes = 'Revenue reporting - CFO dependency'
WHERE object_name = 'finance.daily_revenue';
```

### Day 4-5: Complex Object Identification

Identify SQL objects that require manual intervention:

- Stored procedures with cursor-based logic
- Platform-specific SQL extensions (Teradata QUALIFY, Snowflake FLATTEN)
- Recursive CTEs with non-standard syntax
- User-defined functions with external dependencies
- Materialized views with complex refresh logic

### Day 5: Effort Estimation

Produce the migration LOE (Level of Effort) estimate:

- **Automated transpilation candidates:** Objects with complexity score <= 5
- **Assisted transpilation:** Objects with complexity score 6-8 (LLM + human review)
- **Manual rewrite:** Objects with complexity score 9-10

**Exit criteria for Phase 1:**
- [ ] Migration manifest table populated and reviewed
- [ ] All objects classified as HOT / WARM / COLD
- [ ] Complex objects flagged with remediation notes
- [ ] LOE estimate approved by migration lead

---

## Phase 2: Transpile (Days 6-12)

**Objective:** Convert source SQL to Databricks-compatible SQL using LLM-assisted transpilation, with human review for low-confidence conversions.

### Day 6-7: Transpiler Configuration

1. Open the `transpilation/sql_transpiler.py` notebook.
2. Configure the transpilation parameters:
   - `MODEL_ENDPOINT` - Foundation Model API serving endpoint
   - `SOURCE_TYPE` - Source platform identifier
   - `BATCH_SIZE` - Number of SQL objects per transpilation batch (recommended: 20)
   - `CONFIDENCE_THRESHOLD` - Minimum confidence for auto-approval (recommended: 0.85)

### Day 7-9: Batch Transpilation

Run the transpiler in batch mode against the migration manifest:

1. Start with HOT tier objects to validate the pipeline early.
2. Monitor the transpilation output table for confidence scores.
3. Objects scoring above the confidence threshold are auto-approved.
4. Objects scoring below the threshold are queued for manual review.

The transpiler produces:
- `transpiled_sql` - The converted SQL statement
- `confidence_score` - Model confidence (0.0 to 1.0)
- `change_log` - List of specific transformations applied
- `warnings` - Potential semantic differences flagged by the model

### Day 9-11: Manual Review and Remediation

For each LOW confidence transpilation:

1. Compare source and target SQL side-by-side.
2. Verify semantic equivalence (not just syntactic correctness).
3. Test the transpiled SQL against a sample dataset.
4. Common remediation patterns:
   - **QUALIFY clause** -> Window function with subquery filter
   - **MERGE with UPDATE and DELETE** -> Split into separate operations
   - **Teradata SET tables** -> Add DISTINCT or deduplication logic
   - **Snowflake VARIANT access** -> Convert to Databricks struct/map access
   - **Oracle CONNECT BY** -> Recursive CTE rewrite

### Day 11-12: Transpilation Sign-Off

Complete the transpilation sign-off checklist:

- [ ] All HOT tier objects transpiled and tested
- [ ] All WARM tier objects transpiled (sampling validation acceptable)
- [ ] LOW confidence items manually reviewed and remediated
- [ ] No remaining syntax errors in transpiled SQL
- [ ] Transpilation output table updated with final approved SQL

**Exit criteria for Phase 2:**
- [ ] 100% of HOT and WARM objects transpiled
- [ ] All LOW confidence items reviewed
- [ ] Sign-off checklist completed

---

## Phase 3: Validate (Days 13-18)

**Objective:** Verify data integrity between source and target systems using automated validation harnesses.

### Day 13-14: Validation Configuration

1. Open the `validation/validation_harness.py` notebook.
2. Configure validation parameters:
   - `SOURCE_JDBC_URL` - Source DW connection
   - `TARGET_CATALOG` / `TARGET_SCHEMA` - Databricks target
   - `VALIDATION_LEVEL` - One of: `FULL`, `SAMPLE`, `METADATA_ONLY`
   - `SAMPLE_RATE` - Sampling percentage for SAMPLE mode (default: 10%)

### Day 14-16: Validation Suite Execution

Run the full validation suite. The harness performs three categories of checks:

**Row Count Validation:**
- Compare total row counts between source and target
- Flag mismatches exceeding the configured tolerance (default: 0 rows)
- For partitioned tables, validate counts per partition

**Checksum Validation:**
- Compute column-level checksums (MD5/SHA256) on source and target
- Compare aggregate checksums for each table
- Identify specific columns with discrepancies

**Distribution Validation:**
- Compare statistical distributions for numeric columns (min, max, mean, stddev)
- Compare cardinality for categorical columns
- Compare NULL rates across all columns

### Day 16-17: Incremental Validation for Large Tables

For tables exceeding 1 billion rows:

1. Configure incremental validation with a watermark column (e.g., `updated_at`).
2. Validate in time-based windows (daily, weekly) rather than full-table scans.
3. Use the `conftest.py` integration for CI/CD validation pipelines:

```python
# conftest.py integration example
def test_row_count_finance_daily_revenue():
    source_count = get_source_count("finance.daily_revenue")
    target_count = get_target_count("main.finance.daily_revenue")
    assert source_count == target_count, f"Row count mismatch: {source_count} vs {target_count}"
```

### Day 17-18: Validation Failure Resolution

For each validation failure:

1. Classify the failure: data issue, transpilation bug, or timing difference.
2. For transpilation bugs: return to Phase 2 for remediation.
3. For timing differences: re-run validation with synchronized snapshots.
4. For genuine data issues: document and escalate to data owners.

**Exit criteria for Phase 3:**
- [ ] All HOT tier tables pass row count validation
- [ ] All HOT tier tables pass checksum validation
- [ ] WARM tier tables pass sample validation
- [ ] All failures documented with resolution or accepted risk

---

## Phase 4: Govern (Days 19-22)

**Objective:** Map source DW permissions to Unity Catalog grants, apply data classification tags, and verify lineage preservation.

### Day 19-20: Permission Mapping (Dry Run)

1. Open the `governance/uc_permission_mapper.py` notebook.
2. Run in dry-run mode first:
   - `DRY_RUN = True`
   - `SOURCE_TYPE` - Source platform identifier
3. Review the generated permission mapping report:
   - Source roles/groups mapped to Unity Catalog groups
   - Source privileges mapped to UC GRANT statements
   - Conflicts and unmappable permissions flagged

### Day 20-21: Tagging and Classification

1. Review the `governance/tagging_schema.yml` configuration.
2. Apply data classification tags:
   - `pii` - Personally identifiable information
   - `phi` - Protected health information
   - `financial` - Financial data subject to SOX
   - `confidential` - Business-confidential data
   - `public` - Non-sensitive data
3. Tags are applied at the column level for PII/PHI and at the table level for classification.

### Day 21-22: Permission Execution and Lineage

1. After dry-run review, execute permission mapping with `DRY_RUN = False`.
2. Verify Unity Catalog grants are applied correctly:

```sql
SHOW GRANTS ON SCHEMA main.finance;
SHOW GRANTS ON TABLE main.finance.daily_revenue;
```

3. Verify lineage is preserved in Unity Catalog lineage graphs.
4. Validate that downstream notebooks and dashboards resolve to the new catalog paths.

**Exit criteria for Phase 4:**
- [ ] All permissions mapped and applied
- [ ] Data classification tags applied per tagging schema
- [ ] Lineage graphs verified in Unity Catalog
- [ ] No broken references in downstream consumers

---

## Phase 5: Cutover (Days 23-28)

**Objective:** Deploy incremental synchronization, run parallel operations, and execute the traffic switchover.

### Day 23-24: Incremental Sync Deployment

1. Open the `lakeflow_bridge/incremental_sync.py` notebook.
2. Configure Lakeflow DLT pipelines for each HOT tier table:
   - Source connection parameters
   - Change data capture (CDC) configuration
   - Target Delta table paths
   - Pipeline schedule (recommended: every 15 minutes for HOT tables)
3. Deploy pipelines and verify initial sync completes successfully.

### Day 25-26: Parallel Operations

Run source and target systems in parallel:

1. Route read traffic to both systems simultaneously.
2. Compare query results between source and target for key reports.
3. Monitor latency and performance metrics on both systems.
4. Document any behavioral differences (sort order, NULL handling, precision).

### Day 27: Traffic Switchover

Execute the cutover in a controlled sequence:

1. **Pre-switchover checklist:**
   - [ ] Final validation pass completed (Phase 3 re-run)
   - [ ] All incremental sync pipelines healthy
   - [ ] Rollback procedure tested
   - [ ] Stakeholder notification sent
2. **Switchover sequence:**
   - Pause write traffic to source DW
   - Wait for final CDC sync to complete
   - Run final validation pass
   - Update connection strings / DNS to point to Databricks
   - Resume traffic to Databricks
3. **Post-switchover verification:**
   - Verify all applications connect successfully
   - Run smoke tests on critical reports
   - Monitor error rates for 4 hours

### Day 28: Source DW Decommission Planning

Do NOT immediately decommission the source DW. Plan for:

- 30-day read-only retention period for rollback capability
- Data archive extraction for compliance requirements
- License termination timeline aligned with contract terms
- Final cost comparison: source DW vs. Databricks Lakehouse

**Exit criteria for Phase 5:**
- [ ] All incremental sync pipelines running and healthy
- [ ] Parallel operations validated
- [ ] Traffic switched to Databricks
- [ ] Rollback procedure documented and tested

---

## Phase 6: Stabilize (Days 29-30)

**Objective:** Monitor the new environment, tune performance, document lessons learned, and archive migration artifacts.

### Day 29: Monitoring and Tuning

1. **Monitor DQ dashboards:**
   - Row count trends (detect drift)
   - Query performance metrics (P50, P95, P99 latency)
   - Pipeline failure rates
   - Unity Catalog audit log activity

2. **Performance tuning:**
   - Identify slow queries and optimize with Z-ORDER or LIQUID clustering
   - Review warehouse sizing and auto-scaling configuration
   - Tune Delta table properties (file size, compaction schedule)
   - Set up predictive optimization if available

### Day 30: Documentation and Archival

1. **Document lessons learned:**
   - What worked well in each phase
   - Unexpected challenges and how they were resolved
   - Recommendations for future migrations (WARM/COLD tiers, additional source platforms)

2. **Archive migration artifacts:**
   - Export migration manifest to a permanent location
   - Archive transpilation logs and confidence scores
   - Save validation reports
   - Preserve the original source DDL for reference

3. **Deactivate migration-specific resources:**
   - Scale down or pause incremental sync pipelines (if source DW is decommissioned)
   - Remove temporary service principal permissions
   - Clean up staging tables and temporary schemas

---

## Troubleshooting

### Common Issues and Resolutions

| Issue | Cause | Resolution |
|-------|-------|------------|
| JDBC connection timeout | Firewall or network configuration | Verify security group rules; test with `telnet` from driver node |
| Transpilation confidence consistently low | Unsupported SQL dialect features | Check supported constructs matrix (Appendix B); file manual remediation tickets |
| Row count mismatch after migration | CDC lag or timezone differences | Re-run validation with synchronized snapshots; check timezone settings |
| Permission mapping failures | Source roles without UC equivalents | Create UC groups manually; update mapping configuration |
| DLT pipeline failures | Schema evolution on source | Enable schema evolution in DLT pipeline config; review merge schema options |
| Checksum mismatch on FLOAT columns | Floating-point precision differences | Use DECIMAL types or configure precision tolerance in validation harness |
| Slow validation queries | Full table scans on large tables | Switch to incremental validation; add partition predicates |
| Unity Catalog lineage gaps | Views referencing external locations | Register external locations in UC; update view definitions |

### Emergency Rollback Procedure

If critical issues are discovered post-cutover:

1. Update connection strings / DNS to point back to source DW.
2. Pause all incremental sync pipelines.
3. Verify source DW is still receiving writes (if within retention window).
4. Notify stakeholders of rollback with estimated remediation timeline.
5. Root cause the failure before attempting re-cutover.

---

## Appendix

### Appendix A: Supported Source Platforms

| Platform | Version | Assessment | Transpilation | Validation | Governance |
|----------|---------|------------|---------------|------------|------------|
| Teradata | 16.20+ | Full | Full | Full | Full |
| Snowflake | All | Full | Full | Full | Full |
| Oracle | 12c+ | Full | Full | Full | Full |
| SQL Server | 2016+ | Full | Full | Full | Full |
| Hadoop/Hive | 2.x/3.x | Planned | Planned | Planned | Planned |
| SAS | 9.4+ | Planned | Planned | Planned | Planned |

### Appendix B: SQL Construct Compatibility Matrix

| Source Construct | Teradata | Snowflake | Oracle | SQL Server | Databricks Equivalent |
|-----------------|----------|-----------|--------|------------|----------------------|
| QUALIFY | Native | Native | N/A | N/A | Window + subquery |
| MERGE | Full | Full | Full | Full | MERGE INTO |
| RECURSIVE CTE | Full | Full | CONNECT BY | Full | Recursive CTE |
| LATERAL JOIN | Limited | Full | Full | CROSS APPLY | LATERAL VIEW |
| ARRAY/MAP types | N/A | VARIANT | Nested | N/A | ARRAY / MAP / STRUCT |
| PIVOT/UNPIVOT | Limited | Full | Full | Full | PIVOT / UNPIVOT |
| TEMP tables | VOLATILE | TEMPORARY | GTT | # prefix | TEMPORARY VIEW / Delta |
| Sequences | Full | Full | Full | IDENTITY | GENERATED ALWAYS AS IDENTITY |
| Stored Procedures | SPL | JavaScript | PL/SQL | T-SQL | Python / SQL UDFs |
| Materialized Views | N/A | Full | Full | Indexed Views | Materialized Views (preview) |

---

*This runbook is part of the Data Warehouse Migration Starter Kit, a Brickbuilder Accelerator by Blue Orange Digital.*
