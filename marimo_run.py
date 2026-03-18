import marimo

__generated_with = "0.21.1"
app = marimo.App()


@app.cell(hide_code=True)
def _(mo):
    mo.md(
        r"""
    # Apache Iceberg Write-Audit-Publish (WAP) Pattern Demo

    This notebook demonstrates the WAP pattern for safe data reprocessing in Apache Iceberg.

    ## What is WAP?

    Write-Audit-Publish (WAP) is a pattern that allows you to:
    1. **Write** data to an isolated branch
    2. **Audit** the changes before they affect production
    3. **Publish** validated changes by merging to the main branch

    This is particularly useful for reprocessing scenarios where you need to backfill
    or correct historical data without disrupting active queries.
    """
    )
    return


@app.cell
def _():
    import marimo as mo

    return (mo,)


@app.cell
def _():
    # Import external modules for clean separation
    import pyspark.sql.functions as f
    from datetime import datetime
    from pathlib import Path

    # Import our custom utilities
    from src.spark_config import create_spark_session
    from src.utils_iceberg import (
        create_iceberg_table,
        show_snapshots,
        show_history,
        show_refs,
        show_table_data,
        get_merge_sql,
    )
    from src.wap_operations import (
        get_latest_ingestion_before_cutoff,
        enable_wap,
        create_audit_branch,
        set_wap_branch,
        rollback_to_snapshot,
        fast_forward_branch,
    )
    from src.utils_py4j import run_query_with_commit_properties

    import warnings

    warnings.filterwarnings("ignore")
    return (
        Path,
        create_audit_branch,
        create_iceberg_table,
        create_spark_session,
        datetime,
        enable_wap,
        f,
        fast_forward_branch,
        get_latest_ingestion_before_cutoff,
        get_merge_sql,
        rollback_to_snapshot,
        run_query_with_commit_properties,
        set_wap_branch,
        show_history,
        show_refs,
        show_snapshots,
        show_table_data,
    )


@app.cell(hide_code=True)
def _(mo):
    mo.md(
        r"""
    ## 1. Setup Spark Session
    """
    )
    return


@app.cell
def _(create_spark_session):
    # Create Spark session with Iceberg configuration
    spark = create_spark_session(app_name="iceberg-wap-incremental-pipeline")
    return (spark,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(
        r"""
    ## 2. Configuration
    """
    )
    return


@app.cell
def _():
    # Table configuration
    DATABASE_NAME = "test_db"
    TABLE_NAME = "test_table"
    TMP_VIEW = f"tmp_{TABLE_NAME}_view"
    return DATABASE_NAME, TABLE_NAME, TMP_VIEW


@app.cell(hide_code=True)
def _(mo):
    mo.md(
        r"""
    ## 3. Initial Data Load (Backfill)

    Load historical data to create the initial table state.
    """
    )
    return


@app.cell
def _(Path, datetime, f, spark):
    # Load initial data
    data_path = Path.cwd() / "data"
    df_backfill = spark.read.csv(
        str(data_path / "initial.csv"), header=True
    ).withColumn("ingestion_timestamp", f.lit(datetime(2026, 1, 1, 0, 0)))
    df_backfill.show()
    return data_path, df_backfill


@app.cell
def _(DATABASE_NAME, TABLE_NAME, create_iceberg_table, df_backfill, spark):
    # Create initial table
    create_iceberg_table(spark, df_backfill, DATABASE_NAME, TABLE_NAME)
    return


@app.cell
def _(DATABASE_NAME, TABLE_NAME, show_snapshots, spark):
    # View initial snapshot
    show_snapshots(spark, DATABASE_NAME, TABLE_NAME)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(
        r"""
    ## 4. Incremental Updates

    Process daily incremental data with custom snapshot properties.

    > ⚠️ **Bug introduced on Jan 26:** the pipeline truncates email domains,
    > writing `bob.j@example.com` instead of `bob.johnson@example.com`.
    > The bug affects Jan 26 and Jan 27 data.
    """
    )
    return


@app.cell
def _(DATABASE_NAME, TABLE_NAME, TMP_VIEW, get_merge_sql):
    # Prepare merge SQL statement
    merge_sql = get_merge_sql(DATABASE_NAME, TABLE_NAME, TMP_VIEW)
    return (merge_sql,)


@app.cell
def _(
    TMP_VIEW,
    data_path,
    f,
    merge_sql,
    run_query_with_commit_properties,
    spark,
):
    # Process each day's incremental data
    for month_dir in (data_path / "2026").iterdir():
        for day_dir in sorted(month_dir.iterdir()):
            print(f"Processing: {day_dir.name}")

            # Read daily data
            df_day = spark.read.csv(str(day_dir), header=True).withColumn(
                "ingestion_timestamp", f.to_timestamp(f.col("ingestion_timestamp"))
            )

            # Create temp view and execute merge with custom properties
            df_day.createOrReplaceTempView(TMP_VIEW)
            max_timestamp = spark.sql(
                f"SELECT MAX(ingestion_timestamp) FROM {TMP_VIEW}"
            ).collect()[0][0]

            run_query_with_commit_properties(
                spark, merge_sql, {"max_ingestion_timestamp": str(max_timestamp)}
            )
    return


@app.cell
def _(DATABASE_NAME, TABLE_NAME, show_snapshots, spark):
    # View all snapshots with custom properties
    show_snapshots(spark, DATABASE_NAME, TABLE_NAME)
    return


@app.cell
def _(DATABASE_NAME, TABLE_NAME, show_table_data, spark):
    # View current table data
    show_table_data(spark, DATABASE_NAME, TABLE_NAME)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(
        r"""
    ## 5. WAP Pattern: Reprocess from a Specific Point

    Scenario: A bug introduced on January 26th, 2026 truncated email domains,
    writing `bob.j@example.com` instead of `bob.johnson@example.com`.
    Only Jan 26 data is corrupted — but since we rollback `main` to Jan 25,
    we must **replay Jan 27 as well**, even though it was clean.
    """
    )
    return


@app.cell
def _(DATABASE_NAME, TABLE_NAME, get_latest_ingestion_before_cutoff, spark):
    # Find the snapshot right before our cutoff date
    snapshot_id, ingestion_time = get_latest_ingestion_before_cutoff(
        spark, DATABASE_NAME, TABLE_NAME, cutoff_str="2026-01-26"
    )
    print(f"Latest ingestion before cutoff: {ingestion_time}")
    print(f"Snapshot ID: {snapshot_id}")
    return (snapshot_id,)


@app.cell
def _(DATABASE_NAME, TABLE_NAME, enable_wap, spark):
    # Enable WAP on the table
    enable_wap(spark, DATABASE_NAME, TABLE_NAME)
    return


@app.cell
def _(DATABASE_NAME, TABLE_NAME, create_audit_branch, snapshot_id, spark):
    # Create audit branch from the selected snapshot
    create_audit_branch(spark, DATABASE_NAME, TABLE_NAME, "audit-branch", snapshot_id)
    return


@app.cell
def _(set_wap_branch, spark):
    # Switch to audit branch for isolated work
    set_wap_branch(spark, "audit-branch")
    return


@app.cell
def _(DATABASE_NAME, TABLE_NAME, show_refs, spark):
    # View all branches
    show_refs(spark, DATABASE_NAME, TABLE_NAME)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(
        r"""
    ## 6. Reprocess Corrected Data on Audit Branch

    Re-run the pipeline from the rollback point on the isolated `audit-branch`:
    - **Jan 26** → read from `data/corrected/` (the fixed source)
    - **Jan 27** → read from original `data/` (was clean, but must be replayed)

    `main` remains untouched throughout.
    """
    )
    return


@app.cell
def _(
    TMP_VIEW,
    data_path,
    f,
    merge_sql,
    run_query_with_commit_properties,
    spark,
):
    # Re-run the pipeline on the audit branch:
    # Jan 26 uses corrected source data; Jan 27 was clean but must be replayed
    # since rollback moved main past it.
    days_to_reprocess = [
        (data_path / "corrected" / "2026" / "01" / "26", "corrected"),
        (data_path / "2026" / "01" / "27", "original"),
    ]
    for day_path, source in days_to_reprocess:
        print(f"Reprocessing {day_path.name} ({source} data)")

        df_reprocess = spark.read.csv(str(day_path), header=True).withColumn(
            "ingestion_timestamp", f.to_timestamp(f.col("ingestion_timestamp"))
        )

        df_reprocess.createOrReplaceTempView(TMP_VIEW)
        max_timestamp_rerun = spark.sql(
            f"SELECT MAX(ingestion_timestamp) FROM {TMP_VIEW}"
        ).collect()[0][0]

        run_query_with_commit_properties(
            spark, merge_sql, {"max_ingestion_timestamp": str(max_timestamp_rerun)}
        )
    return


@app.cell
def _(DATABASE_NAME, TABLE_NAME, show_table_data, spark):
    # View data in audit branch — emails should now be correct
    show_table_data(spark, DATABASE_NAME, TABLE_NAME)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(
        r"""
    ## 7. Rollback Main Branch & Publish Audit Branch

    Rollback main branch to the cutoff point, then fast-forward it to match the audit branch.
    """
    )
    return


@app.cell
def _(
    DATABASE_NAME,
    TABLE_NAME,
    rollback_to_snapshot,
    set_wap_branch,
    snapshot_id,
    spark,
):
    # Switch to main branch and rollback
    set_wap_branch(spark, "main")
    rollback_to_snapshot(spark, DATABASE_NAME, TABLE_NAME, snapshot_id)
    return


@app.cell
def _(DATABASE_NAME, TABLE_NAME, show_table_data, spark):
    # View main branch after rollback (before audit merge)
    show_table_data(spark, DATABASE_NAME, TABLE_NAME)
    return


@app.cell
def _(DATABASE_NAME, TABLE_NAME, fast_forward_branch, set_wap_branch, spark):
    # Fast-forward main to match audit branch (Publish step)
    set_wap_branch(spark, "audit-branch")
    fast_forward_branch(spark, DATABASE_NAME, TABLE_NAME, "main", "audit-branch")
    return


@app.cell
def _(DATABASE_NAME, TABLE_NAME, set_wap_branch, show_table_data, spark):
    # View final state on main branch
    set_wap_branch(spark, "main")
    show_table_data(spark, DATABASE_NAME, TABLE_NAME)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(
        r"""
    ## 8. Review Complete History

    Examine the full timeline of operations.
    """
    )
    return


@app.cell
def _(DATABASE_NAME, TABLE_NAME, show_history, spark):
    # View complete history
    show_history(spark, DATABASE_NAME, TABLE_NAME)
    return


@app.cell
def _(DATABASE_NAME, TABLE_NAME, show_snapshots, spark):
    # View all snapshots with custom properties
    show_snapshots(spark, DATABASE_NAME, TABLE_NAME)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(
        r"""
    ## Summary

    We successfully demonstrated the WAP pattern:

    1. ✅ Created initial table with historical data
    2. ✅ Ran incremental pipeline (with corrupted emails on Jan 26-27)
    3. ✅ Identified last good snapshot (Jan 25) via `max_ingestion_timestamp`
    4. ✅ Created isolated `audit-branch` for safe reprocessing
    5. ✅ Re-ran ETL with corrected source data on `audit-branch`
    6. ✅ Rolled back `main` to the last good snapshot
    7. ✅ Published validated changes atomically via fast-forward

    **Key Benefits:**
    - Zero downtime during reprocessing
    - Safe validation before publishing
    - Custom metadata tracking via snapshot properties
    - Full auditability of all operations
    """
    )
    return


if __name__ == "__main__":
    app.run()
