"""
Shared utilities for the EduWorld transformation pipeline (Silver + Gold).
"""

from pyspark.sql import SparkSession

def get_catalog() -> str:
    """
    Returns the catalog this pipeline run should target.

    Reads the eduworld.catalog key from the pipeline's Configuration field (which is set per DABs target — dev, uat, or prod). 
    Falls back to dev so the pipeline remains runnable during interactive development, before any Configuration value has been assigned.
    """
    spark = SparkSession.getActiveSession()
    return spark.conf.get("eduworld.catalog", "dev")

def bronze_table(name: str) -> str:
    """
    Fully-qualified reference to a table published by the ingestion pipeline — a genuinely separate pipeline from this one. Cross-pipeline 
    reads must be fully qualified. 
    """
    return f"{get_catalog()}.eduworld.{name}"
