"""
Bronze layer — file-based sources: categories, products, clickstream.

Follows the same discipline as bronze_cdc.py: Auto Loader as the single ingestion
mechanism regardless of how often a source changes, with explicitly declared
schemas — these are our own locked, known schemas as well, so there is nothing
to infer.

No envelope wrapping here. op/before/after appear in bronze_cdc.py only because
Debezium's CDC format requires them. These sources are plain file drops — already
flat, each already a complete record in itself. An envelope would add complexity
with no benefit.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    DoubleType,
    BooleanType,
)

from utilities.helpers import get_catalog, landing_path

CATEGORIES_SCHEMA = StructType(
    [
        StructField("category_id", StringType()),
        StructField("category_name", StringType()),
        StructField("parent_category_id", StringType()),
        StructField("is_active", BooleanType()),
    ]
)

COURSES_SCHEMA = StructType(
    [
        StructField("course_id", StringType()),
        StructField("sku", StringType()),
        StructField("course_name", StringType()),
        StructField("instructor", StringType()),
        StructField("level", StringType()),
        StructField("category_id", StringType()),
        StructField("lesson_count", LongType()),
        StructField("cost_price", LongType()),
        StructField("retail_price", LongType()),
        StructField("is_active", BooleanType()),
        StructField("launch_date", StringType()),
    ]
)

CLICKSTREAM_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("session_id", StringType()),
        StructField("student_id", StringType()),
        StructField("event_type", StringType()),
        StructField("event_timestamp", StringType()),
        StructField("course_id", StringType()),
        StructField("page_url", StringType()),
        StructField("referrer", StringType()),
        StructField("device_type", StringType()),
        StructField("search_term", StringType()),
        StructField("purchase_id", StringType()),
    ]
)


def _read_file_bronze(subfolder: str, schema: StructType, file_format: str):
    """Shared Auto Loader read, with ingestion metadata attached, for one file source."""
    reader = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", file_format)
        .schema(schema)
    )
    if file_format == "csv":
        reader = reader.option("header", "true")

    return (
        reader.load(landing_path(subfolder))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )

@dp.table(
    name="bronze_categories",
    comment="Raw categories reference data, exactly as exported. Low change frequency, same Auto Loader mechanism as every other source.",
)
def bronze_categories():
    return _read_file_bronze("categories", CATEGORIES_SCHEMA, "csv")


@dp.table(
    name="bronze_courses",
    comment="Raw course catalog export, exactly as it arrived.",
)
def bronze_courses():
    return _read_file_bronze("courses", COURSES_SCHEMA, "csv")


@dp.table(
    name="bronze_clickstream",
    comment="Raw storefront clickstream events, append-only, exactly as they arrived.",
)
def bronze_clickstream():
    return _read_file_bronze("clickstream", CLICKSTREAM_SCHEMA, "json")
