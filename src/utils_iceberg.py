"""Iceberg table and database management utilities."""

from pyspark.sql import SparkSession, DataFrame
import pyspark.sql.functions as f


def create_database(spark: SparkSession, database_name: str) -> None:
    """
    Create a database in the catalog if it doesn't exist.

    Args:
        spark: Spark Session
        database_name: Database name to create
    """
    if spark.sql(f"SHOW DATABASES LIKE '{database_name}'").count() == 0:
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {database_name}")
        print(f"Database {database_name} created!")
    else:
        print(f"Database {database_name} already exists!")


def create_iceberg_table(
    spark: SparkSession,
    df: DataFrame,
    database_name: str,
    table_name: str,
    table_type: str = "iceberg",
) -> None:
    """
    Create an Iceberg table from a DataFrame with custom snapshot properties.

    Args:
        spark: Spark Session
        df: DataFrame to create table from
        database_name: Target database name
        table_name: Target table name
        table_type: Table type (default: 'iceberg')
    """
    full_table_name = f"`{database_name}`.`{table_name}`"

    # Ensure database exists
    create_database(spark, database_name)

    # Drop existing table if present
    spark.sql(f"DROP TABLE IF EXISTS {full_table_name} PURGE")

    # Get max ingestion timestamp for snapshot metadata
    max_ingestion_timestamp = df.agg(f.max("ingestion_timestamp")).collect()[0][0]

    # Create table structure
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {full_table_name} (
            id STRING,
            name STRING,
            email STRING,
            ingestion_timestamp TIMESTAMP
        ) USING {table_type}
    """
    )

    # Append data with snapshot property
    writer = (
        df.writeTo(full_table_name)
        .using(table_type)
        .option(
            "snapshot-property.max_ingestion_timestamp", str(max_ingestion_timestamp)
        )
    )
    writer.append()
    print(f"Table {full_table_name} created with {df.count()} rows")


def show_snapshots(spark: SparkSession, database_name: str, table_name: str) -> None:
    """
    Display all snapshots for a table.

    Args:
        spark: Spark Session
        database_name: Database name
        table_name: Table name
    """
    spark.sql(f"SELECT * FROM {database_name}.{table_name}.snapshots").show(
        truncate=False
    )


def show_history(spark: SparkSession, database_name: str, table_name: str) -> None:
    """
    Display the history of operations for a table.

    Args:
        spark: Spark Session
        database_name: Database name
        table_name: Table name
    """
    spark.sql(
        f"SELECT * FROM {database_name}.{table_name}.history ORDER BY made_current_at"
    ).show(truncate=False)


def show_refs(spark: SparkSession, database_name: str, table_name: str) -> None:
    """
    Display all references (branches and tags) for a table.

    Args:
        spark: Spark Session
        database_name: Database name
        table_name: Table name
    """
    spark.sql(f"SELECT * FROM {database_name}.{table_name}.refs").show()


def show_table_data(
    spark: SparkSession, database_name: str, table_name: str, limit: int | None = None
) -> None:
    """
    Display current table data.

    Args:
        spark: Spark Session
        database_name: Database name
        table_name: Table name
        limit: Optional limit on rows to display
    """
    query = f"SELECT * FROM {database_name}.{table_name}"
    if limit:
        query += f" LIMIT {limit}"
    spark.sql(query).show(truncate=False)


def get_merge_sql(
    database_name: str, table_name: str, tmp_view: str, catalog: str = "local_catalog"
) -> str:
    """
    Generate MERGE SQL statement for upsert operations.

    Args:
        database_name: Target database name
        table_name: Target table name
        tmp_view: Temporary view name containing source data
        catalog: Catalog name (default: 'local_catalog')

    Returns:
        MERGE SQL statement
    """
    return f"""
        MERGE INTO {catalog}.{database_name}.{table_name} target
        USING {tmp_view} source
        ON target.id = source.id
        WHEN MATCHED AND source.operation = 'delete' AND target.ingestion_timestamp < source.ingestion_timestamp THEN DELETE
        WHEN MATCHED AND target.ingestion_timestamp < source.ingestion_timestamp THEN UPDATE SET *
        WHEN NOT MATCHED AND source.operation != 'delete' THEN INSERT *
    """
