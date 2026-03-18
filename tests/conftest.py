"""Shared pytest fixtures for the test suite."""

import pytest
from unittest.mock import MagicMock


class MockRow:
    """Minimal mock for a PySpark Row that supports dict-style access."""

    def __init__(self, **kwargs):
        self._data = kwargs

    def __getitem__(self, key):
        return self._data[key]

    def __contains__(self, key):
        return key in self._data


@pytest.fixture
def mock_spark():
    """Return a MagicMock SparkSession with a chainable .sql().collect() interface."""
    spark = MagicMock()
    spark.sql.return_value.collect.return_value = []
    spark.sql.return_value.count.return_value = 0
    spark.sql.return_value.show.return_value = None
    return spark


@pytest.fixture
def mock_row():
    """Return the MockRow helper class for use in individual tests."""
    return MockRow
