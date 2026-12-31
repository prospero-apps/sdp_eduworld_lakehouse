"""
Shared utilities for the EduWorld ingestion pipeline.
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

def landing_path(subfolder: str) -> str:
    """Builds a path for the landing volume for a given source subfolder."""
    return f"/Volumes/{get_catalog()}/eduworld/landing/{subfolder}"    
