"""Spark session configuration for Iceberg operations."""

from pathlib import Path
from pyspark.sql import SparkSession


def create_spark_session(
    app_name: str = "run-etl-local",
    catalog_name: str = "local_catalog",
    warehouse_dir: Path | None = None,
    derby_dir: Path | None = None,
) -> SparkSession:
    """
    Create and configure a Spark session with Iceberg support.

    Args:
        app_name: Application name for monitoring
        catalog_name: Name of the Iceberg catalog
        warehouse_dir: Path to warehouse directory (default: ./local_catalog/run-etl-local/warehouse)
        derby_dir: Path to Derby metadata directory (default: ./local_catalog/run-etl-local/derby)

    Returns:
        Configured SparkSession with Iceberg extensions
    """
    # Set default paths if not provided
    if warehouse_dir is None:
        catalog_dir = Path.cwd() / "local_catalog" / app_name
        warehouse_dir = catalog_dir / "warehouse"
        derby_dir = catalog_dir / "derby"

    # Create directories if they don't exist
    warehouse_dir.mkdir(parents=True, exist_ok=True)
    derby_dir.mkdir(parents=True, exist_ok=True)

    # Configure Spark session with Iceberg support
    spark_version = "3.5"
    iceberg_version = "1.7.1"

    spark = (
        SparkSession.builder.master("local[*]")
        .appName(app_name)
        .config(
            "spark.jars.packages",
            f"org.apache.iceberg:iceberg-spark-runtime-{spark_version}_2.12:{iceberg_version}",
        )
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(
            f"spark.sql.catalog.{catalog_name}",
            "org.apache.iceberg.spark.SparkCatalog",
        )
        .config("spark.sql.defaultCatalog", catalog_name)
        .config(f"spark.sql.catalog.{catalog_name}.type", "hadoop")
        .config(f"spark.sql.catalog.{catalog_name}.warehouse", str(warehouse_dir))
        .config("spark.driver.extraJavaOptions", f"-Dderby.system.home={derby_dir}")
        .config(
            f"spark.sql.catalog.{catalog_name}.default.write.metadata-flush-after-create",
            "true",
        )
        .config("spark.sql.execution.pythonUDF.arrow.enabled", "true")
        .enableHiveSupport()
        .getOrCreate()
    )

    return spark


def get_catalog_directories(app_name: str = "run-etl-local") -> tuple[Path, Path]:
    """
    Get the catalog directory paths.

    Args:
        app_name: Application name used for directory structure

    Returns:
        Tuple of (warehouse_dir, derby_dir)
    """
    catalog_dir = Path.cwd() / "local_catalog" / app_name
    warehouse_dir = catalog_dir / "warehouse"
    derby_dir = catalog_dir / "derby"
    return warehouse_dir, derby_dir
