from __future__ import annotations

import logging

from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)


def run_query_with_commit_properties(
    spark: SparkSession, sql_query: str, iceberg_snapshot_properties: dict[str, str]
):
    """
    Run a SQL query with custom commit properties in the snapshot summary. This function
    allows you to execute a SQL query on a Spark session and include custom commit
    properties in the snapshot summary of the Iceberg table.

    This use the `CommitMetadata.withCommitProperties` method from the Iceberg
    Spark API, which allows you to pass a map of commit properties and a callable
    that executes the SQL query. The callable is wrapped in a Java class that
    implements the `java.util.concurrent.Callable` interface, allowing it to be
    executed within the Iceberg commit context.

    https://iceberg.apache.org/javadoc/1.4.1/org/apache/iceberg/spark/CommitMetadata.html#withCommitProperties(java.util.Map,java.util.concurrent.Callable,java.lang.Class)

    Args:
        spark (SparkSession): Spark Session instance to execute the SQL query.
        sql_query (str): The SQL query to be executed. This query should be compatible with
            the Iceberg table format and should not include any DDL statements that modify the table schema
            or structure, as these are not supported within the commit context.
        iceberg_snapshot_properties (dict[str, str]): A dictionary of custom commit properties to be included in the snapshot summary.

    Raises:
        RuntimeError: If the Py4J gateway is not initialized or if there is an error
            during the execution of the SQL query.
    """

    gateway = spark.sparkContext._gateway
    if gateway is None:
        raise RuntimeError(
            "Py4J gateway is not initialized. Ensure SparkSession is properly"
            " configured."
        )
    jvm = gateway.jvm

    java_map = jvm.java.util.HashMap()
    for key, value in iceberg_snapshot_properties.items():
        java_map.put(key, value)

    class SparkSqlTask:
        def __init__(self, spark_session, sql_text):
            self.spark = spark_session
            self.sql = sql_text

        def call(self):
            self.spark.sql(self.sql)
            return 0

        class Java:
            implements = ["java.util.concurrent.Callable"]  # noqa: RUF012

    sql_task_wrapper = SparkSqlTask(spark, sql_query)
    runtime_exception_class = jvm.java.lang.Class.forName("java.lang.RuntimeException")

    jvm.org.apache.iceberg.spark.CommitMetadata.withCommitProperties(
        java_map, sql_task_wrapper, runtime_exception_class
    )
    logger.debug(
        "Operation completed successfully with custom properties in the snapshot"
        " summary!"
    )
