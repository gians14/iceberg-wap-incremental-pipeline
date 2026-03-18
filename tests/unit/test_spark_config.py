"""Unit tests for src/spark_config.py."""

from pathlib import Path
from unittest.mock import MagicMock, patch

from src.spark_config import get_catalog_directories, create_spark_session


# ---------------------------------------------------------------------------
# get_catalog_directories  (pure path helper — no Spark needed)
# ---------------------------------------------------------------------------


class TestGetCatalogDirectories:
    def test_returns_two_paths(self):
        warehouse, derby = get_catalog_directories("my-app")
        assert isinstance(warehouse, Path)
        assert isinstance(derby, Path)

    def test_warehouse_ends_with_warehouse(self):
        warehouse, _ = get_catalog_directories("my-app")
        assert warehouse.name == "warehouse"

    def test_derby_ends_with_derby(self):
        _, derby = get_catalog_directories("my-app")
        assert derby.name == "derby"

    def test_app_name_appears_in_path(self):
        warehouse, derby = get_catalog_directories("custom-app")
        assert "custom-app" in str(warehouse)
        assert "custom-app" in str(derby)

    def test_default_app_name(self):
        warehouse, derby = get_catalog_directories()
        assert "run-etl-local" in str(warehouse)

    def test_both_paths_share_common_parent(self):
        warehouse, derby = get_catalog_directories("my-app")
        assert warehouse.parent == derby.parent

    def test_parent_directory_contains_local_catalog(self):
        warehouse, _ = get_catalog_directories("my-app")
        assert "local_catalog" in str(warehouse)


# ---------------------------------------------------------------------------
# create_spark_session
# ---------------------------------------------------------------------------


class TestCreateSparkSession:
    @patch("src.spark_config.SparkSession")
    def test_returns_spark_session(self, mock_spark_cls, tmp_path):
        mock_builder = MagicMock()
        mock_spark_cls.builder = mock_builder
        mock_builder.master.return_value = mock_builder
        mock_builder.appName.return_value = mock_builder
        mock_builder.config.return_value = mock_builder
        mock_builder.enableHiveSupport.return_value = mock_builder
        mock_builder.getOrCreate.return_value = MagicMock()

        result = create_spark_session(
            app_name="test-app",
            warehouse_dir=tmp_path / "warehouse",
            derby_dir=tmp_path / "derby",
        )

        assert result is mock_builder.getOrCreate.return_value

    @patch("src.spark_config.SparkSession")
    def test_creates_warehouse_directory(self, mock_spark_cls, tmp_path):
        mock_builder = MagicMock()
        mock_spark_cls.builder = mock_builder
        mock_builder.master.return_value = mock_builder
        mock_builder.appName.return_value = mock_builder
        mock_builder.config.return_value = mock_builder
        mock_builder.enableHiveSupport.return_value = mock_builder
        mock_builder.getOrCreate.return_value = MagicMock()

        warehouse = tmp_path / "warehouse"
        derby = tmp_path / "derby"

        create_spark_session(
            app_name="test-app",
            warehouse_dir=warehouse,
            derby_dir=derby,
        )

        assert warehouse.exists()

    @patch("src.spark_config.SparkSession")
    def test_creates_derby_directory(self, mock_spark_cls, tmp_path):
        mock_builder = MagicMock()
        mock_spark_cls.builder = mock_builder
        mock_builder.master.return_value = mock_builder
        mock_builder.appName.return_value = mock_builder
        mock_builder.config.return_value = mock_builder
        mock_builder.enableHiveSupport.return_value = mock_builder
        mock_builder.getOrCreate.return_value = MagicMock()

        warehouse = tmp_path / "warehouse"
        derby = tmp_path / "derby"

        create_spark_session(
            app_name="test-app",
            warehouse_dir=warehouse,
            derby_dir=derby,
        )

        assert derby.exists()

    @patch("src.spark_config.SparkSession")
    def test_configures_iceberg_catalog(self, mock_spark_cls, tmp_path):
        mock_builder = MagicMock()
        mock_spark_cls.builder = mock_builder
        mock_builder.master.return_value = mock_builder
        mock_builder.appName.return_value = mock_builder
        mock_builder.config.return_value = mock_builder
        mock_builder.enableHiveSupport.return_value = mock_builder
        mock_builder.getOrCreate.return_value = MagicMock()

        create_spark_session(
            app_name="test-app",
            catalog_name="test_catalog",
            warehouse_dir=tmp_path / "wh",
            derby_dir=tmp_path / "derby",
        )

        config_calls = [c[0] for c in mock_builder.config.call_args_list]
        config_keys = [c[0] for c in config_calls]
        assert any("test_catalog" in k for k in config_keys)

    @patch("src.spark_config.SparkSession")
    def test_sets_app_name(self, mock_spark_cls, tmp_path):
        mock_builder = MagicMock()
        mock_spark_cls.builder = mock_builder
        mock_builder.master.return_value = mock_builder
        mock_builder.appName.return_value = mock_builder
        mock_builder.config.return_value = mock_builder
        mock_builder.enableHiveSupport.return_value = mock_builder
        mock_builder.getOrCreate.return_value = MagicMock()

        create_spark_session(
            app_name="my-custom-app",
            warehouse_dir=tmp_path / "wh",
            derby_dir=tmp_path / "derby",
        )

        mock_builder.appName.assert_called_once_with("my-custom-app")
