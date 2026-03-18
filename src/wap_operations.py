"""Write-Audit-Publish (WAP) pattern operations for Iceberg tables."""

from datetime import datetime
from pyspark.sql import SparkSession


def get_latest_ingestion_before_cutoff(
    spark: SparkSession,
    database_name: str,
    table_name: str,
    cutoff_str: str,
) -> tuple[int | None, datetime | None]:
    """
    Find the latest snapshot created before a specific cutoff time.

    This is useful for reprocessing scenarios where you need to rollback
    to a specific point in time and reprocess data from there.

    Args:
        spark: Spark Session
        database_name: Database name
        table_name: Table name
        cutoff_str: ISO format timestamp string representing the cutoff point

    Returns:
        Tuple of (snapshot_id, ingestion_timestamp) of the latest snapshot before cutoff
    """
    # Query snapshots metadata table
    rows = spark.sql(
        f"SELECT snapshot_id, summary FROM {database_name}.{table_name}.snapshots"
    ).collect()

    # Extract snapshot IDs and their max_ingestion_timestamp from summary
    timestamp_tuples = [
        (row["snapshot_id"], row["summary"].get("max_ingestion_timestamp"))
        for row in rows
        if "max_ingestion_timestamp" in row["summary"]
    ]

    # Convert timestamp strings to datetime objects
    timestamp_tuples = [
        (sid, datetime.fromisoformat(ts)) for sid, ts in timestamp_tuples
    ]

    # Parse cutoff time
    cutoff = datetime.fromisoformat(cutoff_str)

    # Filter for snapshots before cutoff
    filtered = [(sid, ts) for sid, ts in timestamp_tuples if ts <= cutoff]

    # Return snapshot with maximum timestamp before cutoff
    return max(filtered, key=lambda x: x[1]) if filtered else (None, None)


def enable_wap(spark: SparkSession, database_name: str, table_name: str) -> None:
    """
    Enable Write-Audit-Publish (WAP) feature for a table.

    Args:
        spark: Spark Session
        database_name: Database name
        table_name: Table name
    """
    spark.sql(
        f"""
        ALTER TABLE {database_name}.{table_name}
        SET TBLPROPERTIES ('write.wap.enabled' = 'true')
    """
    )
    print(f"WAP enabled for {database_name}.{table_name}")


def create_audit_branch(
    spark: SparkSession,
    database_name: str,
    table_name: str,
    branch_name: str,
    snapshot_id: int,
) -> None:
    """
    Create an audit branch from a specific snapshot.

    Args:
        spark: Spark Session
        database_name: Database name
        table_name: Table name
        branch_name: Name for the audit branch
        snapshot_id: Snapshot ID to branch from
    """
    spark.sql(
        f"""
        ALTER TABLE {database_name}.{table_name}
        CREATE BRANCH `{branch_name}`
        AS OF VERSION {snapshot_id}
    """
    )
    print(f"Branch '{branch_name}' created from snapshot {snapshot_id}")


def set_wap_branch(spark: SparkSession, branch_name: str) -> None:
    """
    Set the current WAP branch for subsequent operations.

    Args:
        spark: Spark Session
        branch_name: Branch name to use
    """
    spark.sql(f"SET spark.wap.branch = {branch_name}")
    print(f"Switched to branch: {branch_name}")


def drop_wap_branch(spark: SparkSession, branch_name: str) -> None:
    """
    Drop a WAP branch after use.

    Args:
        spark: Spark Session
        branch_name: Branch name to drop
    """
    spark.sql(f"ALTER TABLE schema_name.table_name DROP BRANCH {branch_name}")
    print(f"Dropped branch: {branch_name}")


def rollback_to_snapshot(
    spark: SparkSession, database_name: str, table_name: str, snapshot_id: int
) -> None:
    """
    Rollback a table to a specific snapshot.

    Args:
        spark: Spark Session
        database_name: Database name
        table_name: Table name
        snapshot_id: Snapshot ID to rollback to
    """
    spark.sql(
        f"""
        CALL system.rollback_to_snapshot(
            table => '{database_name}.{table_name}',
            snapshot_id => {snapshot_id}
        )
    """
    )
    print(f"Rolled back {database_name}.{table_name} to snapshot {snapshot_id}")


def fast_forward_branch(
    spark: SparkSession,
    database_name: str,
    table_name: str,
    target_branch: str,
    source_branch: str,
) -> None:
    """
    Fast-forward target branch to match source branch.

    This is the "Publish" step in WAP pattern.

    Args:
        spark: Spark Session
        database_name: Database name
        table_name: Table name
        target_branch: Branch to update (typically 'main')
        source_branch: Branch to fast-forward from (typically audit branch)
    """
    spark.sql(
        f"""
        CALL system.fast_forward(
            '{database_name}.{table_name}',
            '{target_branch}',
            '{source_branch}'
        )
    """
    )
    print(f"Fast-forwarded '{target_branch}' to '{source_branch}'")


def remove_orphan_files(
    spark: SparkSession,
    database_name: str,
    table_name: str,
    older_than_ms: int,
    dry_run: bool = True,
) -> None:
    """
    Remove orphaned files from table operations.

    Args:
        spark: Spark Session
        database_name: Database name
        table_name: Table name
        older_than_ms: Unix timestamp in milliseconds - files older than this will be removed
        dry_run: If True, shows what would be removed without deleting
    """
    spark.sql(
        f"""
        CALL system.remove_orphan_files(
            table => '{database_name}.{table_name}',
            older_than => {older_than_ms},
            dry_run => {str(dry_run).lower()}
        )
    """
    )
    print(
        f"Orphan file cleanup {'simulated' if dry_run else 'completed'} for {database_name}.{table_name}"
    )
