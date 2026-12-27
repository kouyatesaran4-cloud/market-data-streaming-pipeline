import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    """Fournit une session Spark à tous les tests."""
    return SparkSession.builder.getOrCreate()
