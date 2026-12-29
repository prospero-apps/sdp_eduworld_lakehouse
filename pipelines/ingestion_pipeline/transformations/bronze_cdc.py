"""
Bronze layer — CDC sources: purchases, purchase_items, students.

Each table keeps the full Debezium envelope (op, ts_ms, before, after) exactly as
received. Flattening is deferred to the Silver layer.
Bronze's purpose is a durable, replayable record of what arrived, so downstream
rebuilds never require going back to the source systems.

Schemas are declared explicitly rather than inferred by Auto Loader. These are
internal, contract-bound CDC sources with a fully known, locked schema —
schema inference is meant for genuinely unknown or externally evolving data,
which this is not.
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


PURCHASES_ROW_SCHEMA = StructType(
    [
        StructField("purchase_id", StringType()),
        StructField("student_id", StringType()),
        StructField("purchase_status", StringType()),
        StructField("purchase_date", StringType()),
        StructField("updated_at", StringType()),
        StructField("payment_method", StringType()),
        StructField("discount_code", StringType()),
        StructField("discount_amount", DoubleType()),
        StructField("total_amount", DoubleType())
    ]
)

PURCHASE_ITEMS_ROW_SCHEMA = StructType(
    [
        StructField("purchase_item_id", StringType()),
        StructField("purchase_id", StringType()),
        StructField("course_id", StringType()),
        StructField("sku", StringType()),
        StructField("quantity", LongType()),
        StructField("unit_price", DoubleType()),
        StructField("line_total", DoubleType()),
        StructField("return_requested", BooleanType()),
        StructField("return_reason", StringType()),
    ]
)

STUDENTS_ROW_SCHEMA = StructType(
    [
        StructField("student_id", StringType()),
        StructField("email", StringType()),
        StructField("first_name", StringType()),
        StructField("last_name", StringType()),
        StructField("phone", StringType()),
        StructField("date_of_birth", StringType()),
        StructField("gender", StringType()),
        StructField("registration_date", StringType()),
        StructField("loyalty_tier", StringType()),
        StructField("address_line1", StringType()),
        StructField("address_line2", StringType()),
        StructField("city", StringType()),
        StructField("state", StringType()),
        StructField("zip_code", StringType()),
        StructField("country", StringType()),
        StructField("is_active", BooleanType()),
        StructField("updated_at", StringType()),
    ]
)


def _envelope_schema(row_schema: StructType) -> StructType:
    """Wraps a row schema in the standard Debezium-flattened envelope shape."""
    return StructType(
        [
            StructField("op", StringType()),
            StructField("ts_ms", LongType()),
            StructField("before", row_schema),
            StructField("after", row_schema)
        ]
    )

def _read_cdc_bronze(subfolder: str, row_schema: StructType):
    """Shared Auto Loader read, with ingestion metadata attached, for one CDC source."""
    return (
        spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .schema(_envelope_schema(row_schema))
            .load(landing_path(subfolder))
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source_file", F.col("_metadata.file_path"))
    )

@dp.table(
    name="bronze_purchases",
    comment="Raw Debezium CDC envelope for purchases, exactly as it arrived. Not flattened yet."
)
def bronze_purchases():
    return _read_cdc_bronze("purchases_cdc", PURCHASES_ROW_SCHEMA)
    

@dp.table(
    name="bronze_purchase_items",
    comment="Raw Debezium CDC envelope for purchase_items, exactly as it arrived. Not flattened yet.",
)
def bronze_purchase_items():
    return _read_cdc_bronze("purchase_items_cdc", PURCHASE_ITEMS_ROW_SCHEMA)

@dp.table(
    name="bronze_students",
    comment="Raw Debezium CDC envelope for students, exactly as it arrived. Not flattened yet.",
)
def bronze_students():
    return _read_cdc_bronze("students_cdc", STUDENTS_ROW_SCHEMA)    

