"""Unit tests for src/utils_iceberg.py."""

from unittest.mock import MagicMock

from src.utils_iceberg import (
    create_database,
    get_merge_sql,
    show_table_data,
)


# ---------------------------------------------------------------------------
# get_merge_sql  (pure function — no Spark needed)
# ---------------------------------------------------------------------------


class TestGetMergeSql:
    def test_returns_string(self):
        sql = get_merge_sql("db", "tbl", "src_view")
        assert isinstance(sql, str)

    def test_contains_merge_into(self):
        sql = get_merge_sql("db", "tbl", "src_view")
        assert "MERGE INTO" in sql.upper()

    def test_target_uses_catalog_database_table(self):
        sql = get_merge_sql("my_db", "my_table", "src_view", catalog="my_catalog")
        assert "my_catalog.my_db.my_table" in sql

    def test_source_is_tmp_view(self):
        sql = get_merge_sql("db", "tbl", "my_tmp_view")
        assert "my_tmp_view" in sql

    def test_default_catalog_is_local_catalog(self):
        sql = get_merge_sql("db", "tbl", "view")
        assert "local_catalog" in sql

    def test_contains_delete_clause(self):
        sql = get_merge_sql("db", "tbl", "view")
        assert "DELETE" in sql.upper()

    def test_contains_update_clause(self):
        sql = get_merge_sql("db", "tbl", "view")
        assert "UPDATE SET" in sql.upper()

    def test_contains_insert_clause(self):
        sql = get_merge_sql("db", "tbl", "view")
        assert "INSERT" in sql.upper()

    def test_join_on_id_column(self):
        sql = get_merge_sql("db", "tbl", "view")
        assert "target.id = source.id" in sql

    def test_delete_guarded_by_operation_column(self):
        sql = get_merge_sql("db", "tbl", "view")
        assert "source.operation = 'delete'" in sql

    def test_insert_excludes_delete_rows(self):
        sql = get_merge_sql("db", "tbl", "view")
        # INSERT should not fire for delete operations
        assert "source.operation != 'delete'" in sql

    def test_custom_catalog_reflected_in_sql(self):
        sql = get_merge_sql("db", "tbl", "view", catalog="glue_catalog")
        assert "glue_catalog.db.tbl" in sql
        assert "local_catalog" not in sql


# ---------------------------------------------------------------------------
# create_database
# ---------------------------------------------------------------------------


class TestCreateDatabase:
    def test_creates_database_when_not_exists(self):
        spark = MagicMock()
        spark.sql.return_value.count.return_value = 0  # db not found

        create_database(spark, "new_db")

        sql_calls = [c[0][0] for c in spark.sql.call_args_list]
        create_calls = [s for s in sql_calls if "CREATE DATABASE" in s.upper()]
        assert len(create_calls) == 1
        assert "new_db" in create_calls[0]

    def test_skips_creation_when_database_already_exists(self):
        spark = MagicMock()
        spark.sql.return_value.count.return_value = 1  # db already exists

        create_database(spark, "existing_db")

        sql_calls = [c[0][0] for c in spark.sql.call_args_list]
        create_calls = [s for s in sql_calls if "CREATE DATABASE" in s.upper()]
        assert len(create_calls) == 0

    def test_show_databases_includes_database_name(self):
        spark = MagicMock()
        spark.sql.return_value.count.return_value = 0

        create_database(spark, "target_db")

        first_sql = spark.sql.call_args_list[0][0][0]
        assert "target_db" in first_sql
        assert "SHOW DATABASES" in first_sql.upper()


# ---------------------------------------------------------------------------
# show_table_data
# ---------------------------------------------------------------------------


class TestShowTableData:
    def test_queries_correct_table(self):
        spark = MagicMock()

        show_table_data(spark, "my_db", "my_table")

        sql_called = spark.sql.call_args[0][0]
        assert "my_db.my_table" in sql_called

    def test_no_limit_by_default(self):
        spark = MagicMock()

        show_table_data(spark, "db", "tbl")

        sql_called = spark.sql.call_args[0][0]
        assert "LIMIT" not in sql_called.upper()

    def test_appends_limit_when_provided(self):
        spark = MagicMock()

        show_table_data(spark, "db", "tbl", limit=10)

        sql_called = spark.sql.call_args[0][0]
        assert "LIMIT 10" in sql_called.upper()

    def test_calls_show_on_result(self):
        spark = MagicMock()

        show_table_data(spark, "db", "tbl")

        spark.sql.return_value.show.assert_called_once()
