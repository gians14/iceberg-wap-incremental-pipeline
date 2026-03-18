"""Unit tests for src/wap_operations.py."""

from datetime import datetime
from unittest.mock import MagicMock

from src.wap_operations import (
    get_latest_ingestion_before_cutoff,
    enable_wap,
    create_audit_branch,
    set_wap_branch,
    rollback_to_snapshot,
    fast_forward_branch,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


class MockRow:
    """Minimal PySpark Row substitute with dict-style access."""

    def __init__(self, snapshot_id, summary):
        self._data = {"snapshot_id": snapshot_id, "summary": summary}

    def __getitem__(self, key):
        return self._data[key]


def _make_spark_with_rows(*rows):
    """Return a mock SparkSession whose .sql().collect() yields *rows*."""
    spark = MagicMock()
    spark.sql.return_value.collect.return_value = list(rows)
    return spark


# ---------------------------------------------------------------------------
# get_latest_ingestion_before_cutoff
# ---------------------------------------------------------------------------


class TestGetLatestIngestionBeforeCutoff:
    def test_returns_correct_snapshot_before_cutoff(self):
        rows = [
            MockRow(1, {"max_ingestion_timestamp": "2026-25-01T00:00:00"}),
            MockRow(2, {"max_ingestion_timestamp": "2026-25-02T00:00:00"}),
            MockRow(3, {"max_ingestion_timestamp": "2026-25-03T00:00:00"}),
        ]
        spark = _make_spark_with_rows(*rows)

        snapshot_id, ts = get_latest_ingestion_before_cutoff(
            spark, "db", "tbl", "2026-25-26"
        )

        assert snapshot_id == 2
        assert ts == datetime(2025, 11, 2)

    def test_returns_none_when_all_snapshots_are_after_cutoff(self):
        rows = [
            MockRow(10, {"max_ingestion_timestamp": "2026-25-05T00:00:00"}),
            MockRow(11, {"max_ingestion_timestamp": "2026-25-06T00:00:00"}),
        ]
        spark = _make_spark_with_rows(*rows)

        snapshot_id, ts = get_latest_ingestion_before_cutoff(
            spark, "db", "tbl", "2026-25-25"
        )

        assert snapshot_id is None
        assert ts is None

    def test_returns_none_when_no_rows(self):
        spark = _make_spark_with_rows()

        snapshot_id, ts = get_latest_ingestion_before_cutoff(
            spark, "db", "tbl", "2026-25-25"
        )

        assert snapshot_id is None
        assert ts is None

    def test_ignores_snapshots_without_ingestion_timestamp(self):
        rows = [
            MockRow(1, {}),  # no key
            MockRow(2, {"other_key": "value"}),  # wrong key
            MockRow(3, {"max_ingestion_timestamp": "2026-25-01T00:00:00"}),  # valid
        ]
        spark = _make_spark_with_rows(*rows)

        snapshot_id, ts = get_latest_ingestion_before_cutoff(
            spark, "db", "tbl", "2026-25-26"
        )

        assert snapshot_id == 3

    def test_picks_latest_among_multiple_valid_snapshots(self):
        rows = [
            MockRow(1, {"max_ingestion_timestamp": "2026-25-01T00:00:00"}),
            MockRow(2, {"max_ingestion_timestamp": "2026-25-01T12:00:00"}),
            MockRow(3, {"max_ingestion_timestamp": "2026-25-01T06:00:00"}),
        ]
        spark = _make_spark_with_rows(*rows)

        snapshot_id, ts = get_latest_ingestion_before_cutoff(
            spark, "db", "tbl", "2026-25-26"
        )

        assert snapshot_id == 2

    def test_includes_snapshot_exactly_at_cutoff(self):
        rows = [
            MockRow(1, {"max_ingestion_timestamp": "2026-25-02T00:00:00"}),
        ]
        spark = _make_spark_with_rows(*rows)

        snapshot_id, ts = get_latest_ingestion_before_cutoff(
            spark, "db", "tbl", "2026-25-26"
        )

        # cutoff_str "2026-25-26" parses to datetime(2026, 25, 2, 0, 0, 0) — exact match is included
        assert snapshot_id == 1

    def test_queries_correct_snapshots_table(self):
        spark = _make_spark_with_rows()

        get_latest_ingestion_before_cutoff(spark, "my_db", "my_table", "2026-25-25")

        sql_called = spark.sql.call_args[0][0]
        assert "my_db.my_table.snapshots" in sql_called


# ---------------------------------------------------------------------------
# enable_wap
# ---------------------------------------------------------------------------


class TestEnableWap:
    def test_sets_wap_table_property(self):
        spark = MagicMock()

        enable_wap(spark, "my_db", "my_table")

        sql_called = spark.sql.call_args[0][0]
        assert "write.wap.enabled" in sql_called
        assert "'true'" in sql_called
        assert "my_db.my_table" in sql_called

    def test_calls_alter_table(self):
        spark = MagicMock()

        enable_wap(spark, "db", "tbl")

        sql_called = spark.sql.call_args[0][0]
        assert "ALTER TABLE" in sql_called.upper()


# ---------------------------------------------------------------------------
# create_audit_branch
# ---------------------------------------------------------------------------


class TestCreateAuditBranch:
    def test_creates_branch_from_snapshot(self):
        spark = MagicMock()

        create_audit_branch(spark, "db", "tbl", "audit-branch", snapshot_id=42)

        sql_called = spark.sql.call_args[0][0]
        assert "audit-branch" in sql_called
        assert "42" in sql_called
        assert "CREATE BRANCH" in sql_called.upper()

    def test_uses_correct_table_reference(self):
        spark = MagicMock()

        create_audit_branch(spark, "my_db", "my_table", "branch-x", snapshot_id=99)

        sql_called = spark.sql.call_args[0][0]
        assert "my_db.my_table" in sql_called


# ---------------------------------------------------------------------------
# set_wap_branch
# ---------------------------------------------------------------------------


class TestSetWapBranch:
    def test_sets_spark_wap_branch_config(self):
        spark = MagicMock()

        set_wap_branch(spark, "audit-branch")

        sql_called = spark.sql.call_args[0][0]
        assert "spark.wap.branch" in sql_called
        assert "audit-branch" in sql_called


# ---------------------------------------------------------------------------
# rollback_to_snapshot
# ---------------------------------------------------------------------------


class TestRollbackToSnapshot:
    def test_calls_rollback_procedure(self):
        spark = MagicMock()

        rollback_to_snapshot(spark, "db", "tbl", snapshot_id=7)

        sql_called = spark.sql.call_args[0][0]
        assert "rollback_to_snapshot" in sql_called.lower()
        assert "7" in sql_called

    def test_includes_table_reference(self):
        spark = MagicMock()

        rollback_to_snapshot(spark, "my_db", "my_table", snapshot_id=1)

        sql_called = spark.sql.call_args[0][0]
        assert "my_db.my_table" in sql_called


# ---------------------------------------------------------------------------
# fast_forward_branch
# ---------------------------------------------------------------------------


class TestFastForwardBranch:
    def test_calls_fast_forward_procedure(self):
        spark = MagicMock()

        fast_forward_branch(spark, "db", "tbl", "main", "audit-branch")

        sql_called = spark.sql.call_args[0][0]
        assert "fast_forward" in sql_called.lower()

    def test_includes_source_and_target_branch(self):
        spark = MagicMock()

        fast_forward_branch(spark, "db", "tbl", "main", "audit-branch")

        sql_called = spark.sql.call_args[0][0]
        assert "main" in sql_called
        assert "audit-branch" in sql_called

    def test_includes_table_reference(self):
        spark = MagicMock()

        fast_forward_branch(spark, "my_db", "my_table", "main", "audit-branch")

        sql_called = spark.sql.call_args[0][0]
        assert "my_db.my_table" in sql_called
