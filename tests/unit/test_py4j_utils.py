"""Unit tests for src/utils_py4j.py."""

import pytest
from unittest.mock import MagicMock

from src.utils_py4j import run_query_with_commit_properties


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_spark_with_gateway():
    """Return a mock SparkSession with a fully mocked Py4J gateway."""
    spark = MagicMock()

    # Build a fake JVM tree
    jvm = MagicMock()
    java_map = MagicMock()
    jvm.java.util.HashMap.return_value = java_map
    jvm.java.lang.Class.forName.return_value = MagicMock()
    jvm.org.apache.iceberg.spark.CommitMetadata.withCommitProperties = MagicMock()

    gateway = MagicMock()
    gateway.jvm = jvm

    spark.sparkContext._gateway = gateway

    return spark, jvm, java_map


# ---------------------------------------------------------------------------
# run_query_with_commit_properties
# ---------------------------------------------------------------------------


class TestRunQueryWithCommitProperties:
    def test_raises_runtime_error_when_gateway_is_none(self):
        spark = MagicMock()
        spark.sparkContext._gateway = None

        with pytest.raises(RuntimeError, match="Py4J gateway is not initialized"):
            run_query_with_commit_properties(spark, "SELECT 1", {})

    def test_puts_all_properties_in_java_map(self):
        spark, jvm, java_map = _make_spark_with_gateway()

        props = {"key1": "val1", "key2": "val2"}
        run_query_with_commit_properties(spark, "SELECT 1", props)

        put_calls = {args for args, _ in java_map.put.call_args_list}
        assert ("key1", "val1") in put_calls
        assert ("key2", "val2") in put_calls

    def test_puts_each_property_exactly_once(self):
        spark, jvm, java_map = _make_spark_with_gateway()

        run_query_with_commit_properties(spark, "SELECT 1", {"k": "v"})

        assert java_map.put.call_count == 1

    def test_calls_with_commit_properties(self):
        spark, jvm, java_map = _make_spark_with_gateway()

        run_query_with_commit_properties(spark, "SELECT 1", {"k": "v"})

        jvm.org.apache.iceberg.spark.CommitMetadata.withCommitProperties.assert_called_once()

    def test_passes_java_map_to_commit_metadata(self):
        spark, jvm, java_map = _make_spark_with_gateway()

        run_query_with_commit_properties(spark, "SELECT 1", {"k": "v"})

        args = (
            jvm.org.apache.iceberg.spark.CommitMetadata.withCommitProperties.call_args[
                0
            ]
        )
        assert args[0] is java_map

    def test_sql_task_executes_correct_query(self):
        spark, jvm, java_map = _make_spark_with_gateway()

        run_query_with_commit_properties(spark, "SELECT 42", {"k": "v"})

        # The SparkSqlTask wrapper is passed as the second argument to withCommitProperties
        args = (
            jvm.org.apache.iceberg.spark.CommitMetadata.withCommitProperties.call_args[
                0
            ]
        )
        sql_task = args[1]
        sql_task.call()

        spark.sql.assert_called_with("SELECT 42")

    def test_works_with_empty_properties(self):
        spark, jvm, java_map = _make_spark_with_gateway()

        # Should not raise
        run_query_with_commit_properties(spark, "SELECT 1", {})

        java_map.put.assert_not_called()
        jvm.org.apache.iceberg.spark.CommitMetadata.withCommitProperties.assert_called_once()

    def test_creates_new_java_hashmap(self):
        spark, jvm, java_map = _make_spark_with_gateway()

        run_query_with_commit_properties(spark, "SELECT 1", {})

        jvm.java.util.HashMap.assert_called_once()
