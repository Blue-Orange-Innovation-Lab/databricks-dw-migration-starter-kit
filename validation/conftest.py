"""
Validation Test Harness -- pytest conftest.py
==============================================

CI/CD integration for the Data Warehouse Migration Starter Kit (Component 3).
Brickbuilder Accelerator by Blue Orange Digital.

Run with:
    pytest validation/ -v --tb=short

This module provides fixtures for a Spark session, source connection details,
and the target Unity Catalog configuration. Parametrized tests read from the
``validation_results`` UC table written by ``validation_harness.py`` and assert
that every check passed (match = True).

Environment variables (set in your CI pipeline or Databricks job context):
    VALIDATION_CATALOG   -- Unity Catalog name (default: migration_target)
    VALIDATION_SCHEMA    -- Target schema name (default: default)
    SOURCE_JDBC_URL      -- JDBC connection string for the source DW
    SOURCE_TYPE          -- One of: sqlserver, oracle, postgres, mysql, snowflake, redshift
"""

from __future__ import annotations

import os
from typing import Generator

import pytest


# ---------------------------------------------------------------------------
# Fixture: Spark session
# ---------------------------------------------------------------------------

@pytest.fixture(scope="session")
def spark():
    """
    Provide a SparkSession for the test run.

    In a Databricks Repo or job, the session is already available.
    For local testing, a minimal local session is created.
    """
    try:
        from pyspark.sql import SparkSession

        existing = SparkSession.getActiveSession()
        if existing is not None:
            return existing

        return (
            SparkSession.builder
            .master("local[*]")
            .appName("validation-harness-tests")
            .config("spark.sql.warehouse.dir", "/tmp/spark-warehouse")
            .getOrCreate()
        )
    except ImportError:
        pytest.skip("PySpark is not installed; skipping Spark-dependent tests")


# ---------------------------------------------------------------------------
# Fixture: catalog and schema configuration
# ---------------------------------------------------------------------------

@pytest.fixture(scope="session")
def catalog() -> str:
    """Return the Unity Catalog name from the environment."""
    return os.environ.get("VALIDATION_CATALOG", "migration_target")


@pytest.fixture(scope="session")
def schema() -> str:
    """Return the target schema name from the environment."""
    return os.environ.get("VALIDATION_SCHEMA", "default")


@pytest.fixture(scope="session")
def results_table(catalog: str, schema: str) -> str:
    """Fully-qualified name of the validation results table."""
    return f"{catalog}.{schema}.validation_results"


# ---------------------------------------------------------------------------
# Fixture: source connection
# ---------------------------------------------------------------------------

@pytest.fixture(scope="session")
def source_jdbc_url() -> str:
    """JDBC URL for the source data warehouse."""
    url = os.environ.get("SOURCE_JDBC_URL", "")
    if not url:
        pytest.skip("SOURCE_JDBC_URL not set; skipping source-dependent tests")
    return url


@pytest.fixture(scope="session")
def source_type() -> str:
    """Source data warehouse type identifier."""
    return os.environ.get("SOURCE_TYPE", "sqlserver")


# ---------------------------------------------------------------------------
# Fixture: load validation results
# ---------------------------------------------------------------------------

@pytest.fixture(scope="session")
def validation_results(spark, results_table: str) -> list[dict]:
    """
    Read all rows from the validation_results UC table and return them
    as a list of dictionaries for parametrized test consumption.
    """
    try:
        df = spark.table(results_table)
        rows = df.collect()
    except Exception as exc:
        pytest.skip(
            f"Could not read {results_table}: {exc}. "
            "Run validation_harness.py first to populate results."
        )
        return []

    return [row.asDict() for row in rows]


# ---------------------------------------------------------------------------
# Parametrized test IDs
# ---------------------------------------------------------------------------

def _result_id(result: dict) -> str:
    """Generate a readable pytest node ID from a validation result row."""
    parts = [result.get("table_name", "?"), result.get("validation_type", "?")]
    col = result.get("column_name")
    if col:
        parts.append(col)
    pkey = result.get("partition_value")
    if pkey:
        parts.append(f"p={pkey}")
    return "::".join(parts)


# ---------------------------------------------------------------------------
# Parametrized test: every validation check must pass
# ---------------------------------------------------------------------------

def pytest_generate_tests(metafunc):
    """
    Dynamically parametrize test functions that request ``validation_result``.

    Each row from the validation_results table becomes a separate test case
    so failures are reported per-table, per-check in CI output.
    """
    if "validation_result" in metafunc.fixturenames:
        results = metafunc.config._validation_results  # set in pytest_configure
        if results:
            metafunc.parametrize(
                "validation_result",
                results,
                ids=[_result_id(r) for r in results],
            )


def pytest_configure(config):
    """Pre-load validation results so parametrization can happen at collection time."""
    config._validation_results = []


@pytest.fixture(autouse=True, scope="session")
def _load_results_into_config(request, validation_results):
    """Inject loaded validation results into the pytest config for parametrization."""
    request.config._validation_results = validation_results


# ---------------------------------------------------------------------------
# Test functions
# ---------------------------------------------------------------------------

class TestValidationResults:
    """Assert that every validation check recorded by the harness passed."""

    def test_validation_check_passed(self, validation_result: dict):
        """Each validation result row must have match=True."""
        table = validation_result.get("table_name", "unknown")
        vtype = validation_result.get("validation_type", "unknown")
        col = validation_result.get("column_name", "")
        delta = validation_result.get("delta_pct", 0.0)
        source_val = validation_result.get("source_value", "")
        target_val = validation_result.get("target_value", "")
        details = validation_result.get("details", "")

        context = (
            f"Table: {table}, Type: {vtype}"
            f"{f', Column: {col}' if col else ''}"
            f", Source: {source_val}, Target: {target_val}"
            f", Delta: {delta}%"
            f"{f', Details: {details}' if details else ''}"
        )

        assert validation_result["match"] is True, (
            f"Validation FAILED -- {context}"
        )


class TestValidationCompleteness:
    """Verify that validation results exist and cover expected checks."""

    def test_results_not_empty(self, validation_results: list[dict]):
        """At least one validation result must exist."""
        assert len(validation_results) > 0, (
            "No validation results found. Run validation_harness.py first."
        )

    def test_row_count_checks_present(self, validation_results: list[dict]):
        """Every validated table should have at least one row_count check."""
        tables_with_rc = {
            r["table_name"]
            for r in validation_results
            if r["validation_type"] == "row_count"
        }
        all_tables = {r["table_name"] for r in validation_results}
        missing = all_tables - tables_with_rc
        assert not missing, (
            f"Tables missing row_count validation: {sorted(missing)}"
        )

    def test_no_unexpected_high_delta(self, validation_results: list[dict]):
        """Flag any check with delta > 50% as suspicious even if marked as match."""
        suspicious = [
            r for r in validation_results
            if r.get("delta_pct", 0.0) > 50.0 and r.get("match") is True
        ]
        assert len(suspicious) == 0, (
            f"{len(suspicious)} check(s) passed with delta > 50%: "
            f"{[(r['table_name'], r['validation_type'], r['delta_pct']) for r in suspicious]}"
        )
