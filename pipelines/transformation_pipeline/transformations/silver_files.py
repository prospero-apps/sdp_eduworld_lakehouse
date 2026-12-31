"""
# Silver layer — file-backed tables:
#   - courses, categories: snapshot/reference data (slowly changing dimensions)
#   - clickstream: event/timeseries data (append-heavy fact feed)
#
# Type casting:
#   launch_date lands in bronze as a plain StringType; cast it to a real date
#   here so downstream queries get proper date semantics.
#
# Data quality:
#   Business rules are report-only (expect_all). Two flavors:
#     - courses, categories (AUTO CDC targets): pass expect_all directly to
#       create_streaming_table as a native parameter.
#     - clickstream (not an AUTO CDC target): stack the @dp.expect_all
#       decorator on a plain @dp.table.
#   categories itself has no business rules — nothing to declare.
#
# Primary keys (courses, categories):
#   Declared via the schema= parameter of create_streaming_table. Note that
#   schema= enumerates the FULL output column list, not just the constraint —
#   if the table's query changes, update this schema string to match or table
#   creation will fail.
#
# Foreign keys:
#   Not declared. A schema-embedded FK needs its parent table's PK to exist first, 
#   and nothing in the pipeline's dependency graph can enforce that ordering from 
#   a schema string alone.
"""

from pyspark import pipelines as dp
from pyspark.sql.functions import col

from utilities.helpers import bronze_table

# ---------------------------------------------------------------------------
# courses — snapshot source, AUTO CDC upsert (SCD Type 1), report-only rule
# ---------------------------------------------------------------------------

COURSES_RULES = {
    "retail_above_cost": "retail_price > cost_price",
}


@dp.view
def courses_change_feed():
    return (
        spark.readStream.table(bronze_table("bronze_courses_valid"))
        .withColumn("launch_date", col("launch_date").cast("date"))
    )


dp.create_streaming_table(
    name="silver_courses",
    comment="Courses, current state only. Upserted by course_id, latest file wins.",
    expect_all=COURSES_RULES,
    schema="""
        course_id STRING NOT NULL,
        sku STRING,
        course_name STRING,
        instructor STRING,
        level STRING,
        category_id STRING,
        lesson_count LONG,
        cost_price LONG,
        retail_price LONG,
        is_active BOOLEAN,
        launch_date DATE,
        CONSTRAINT pk_silver_courses PRIMARY KEY (course_id)
    """,
)

dp.create_auto_cdc_flow(
    target="silver_courses",
    source="courses_change_feed",
    keys=["course_id"],
    sequence_by="_ingested_at",
    stored_as_scd_type=1,
    except_column_list= ["_ingested_at", "_source_file", "is_quarantined"]
)

# ---------------------------------------------------------------------------
# categories — snapshot source, AUTO CDC upsert (SCD Type 1)
# ---------------------------------------------------------------------------

@dp.view
def categories_change_feed():
    return spark.readStream.table(bronze_table("bronze_categories_valid"))


dp.create_streaming_table(
    name="silver_categories",
    comment="Categories, current state only. Upserted by category_id, latest file wins.",
    schema="""
        category_id STRING NOT NULL,
        category_name STRING,
        parent_category_id STRING,
        is_active BOOLEAN,
        CONSTRAINT pk_silver_categories PRIMARY KEY (category_id)
    """,
)

dp.create_auto_cdc_flow(
    target="silver_categories",
    source="categories_change_feed",
    keys=["category_id"],
    sequence_by="_ingested_at",
    stored_as_scd_type=1,
    except_column_list= ["_ingested_at", "_source_file", "is_quarantined"]
)

# ---------------------------------------------------------------------------
# clickstream — event/timeseries sources, report-only rules
# ---------------------------------------------------------------------------

CLICKSTREAM_RULES = {
    "purchase_completed": "NOT (event_type = 'purchase' AND purchase_id IS NULL)",
    "course_event_has_course": "NOT (event_type IN ('course_view', 'add_to_cart') AND course_id IS NULL)",
}


@dp.table(
    comment="Clickstream events, conformed — real timestamp type. Already an append-only "
    "event log, so no merge logic is needed; every row is naturally distinct.",
)
@dp.expect_all(CLICKSTREAM_RULES)
def silver_clickstream():
    return (
        spark.readStream.table(bronze_table("bronze_clickstream_valid"))
        .withColumn("event_timestamp", col("event_timestamp").cast("timestamp"))
        .drop("_ingested_at", "_source_file", "is_quarantined")
    )
