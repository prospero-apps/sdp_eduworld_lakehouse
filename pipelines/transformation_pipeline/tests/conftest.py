"""
Shared pytest fixtures for the transformation_pipeline unit tests.

local_spark: a lightweight, local-only SparkSession with no Databricks
cluster, catalog, or network access.

sys.path setup: ensures logic/logic.py can be imported by module name alone
(e.g. `from logic import compute_daily_revenue`), mirroring how the real
Lakeflow pipeline resolves imports from files outside the transformations
folder — so tests and the pipeline use the same import style.
"""

import os
import sys
 
import pytest
from pyspark.sql import SparkSession

_LOGIC_DIR = os.path.join(os.path.dirname(__file__), "..", "logic")
sys.path.insert(0, os.path.abspath(_LOGIC_DIR))

@pytest.fixture(scope="session")
def local_spark():
    """Reuse an active SparkSession (Databricks) or fall back to a local
    one (bare CI runner) via getActiveSession() — so the same fixture
    works in both environments.
    """
    active = SparkSession.getActiveSession()
    if active is not None:
        yield active
        return
           
    if os.environ.get("DATABRICKS_HOST"):
        # Databricks (pytest subprocess): connect to serverless compute via
        # ambient workspace credentials — the inherited SPARK_REMOTE
        # unix-socket URL cannot be used by a subprocess.
        from databricks.connect import DatabricksSession
        spark = (
            DatabricksSession.builder
            .serverless(True)
            .getOrCreate()
        )
        spark.conf.set("spark.sql.shuffle.partitions", "2")
    else:
        # Bare CI runner (no Databricks): start a genuinely local session.
        spark = (
            SparkSession.builder
            .master("local[2]")
            .appName("eduworld-unit-tests")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )

        yield spark
        spark.stop()
