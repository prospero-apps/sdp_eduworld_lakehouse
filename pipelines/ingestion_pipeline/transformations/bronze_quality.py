"""
Bronze quality — the quarantine pattern, rolled out to all 6 bronze tables.

Layering — a separate step on top of bronze, not part of it: the bronze tables
themselves keep their existing contract — exactly what arrived, untouched.
This file reads from those tables and tags each row with a quality verdict as
a distinct downstream step. Ingestion code therefore never needs to know that
quality rules exist, and those rules can evolve on their own.

expect_all, not expect_all_or_drop or expect_all_or_fail: failing hard stops
the entire pipeline over a single bad row; dropping silently loses that row
with nobody the wiser. expect_all takes the middle path — every row is kept
and merely tagged: nothing lost, nothing blocked.

Scope — structural checks only, never business checks: each rule below can be
judged on one row in isolation. Deduplication, SCD Type 2 correctness, and
cross-table referential integrity are semantic rules that need more context
than a single row can provide — they belong in Silver.

Publishing — corrected after live testing: the *_quality_check tagging tables
are private=True deliberately; nobody outside this pipeline needs the raw
tagging step. But *_valid and *_quarantined are intentionally neither private
nor plain @dp.view — private tables and views alike are pipeline-scoped, and
neither can be read from another pipeline, Databricks SQL, a dashboard, or an
alert. Silver runs as its own separate pipeline (eduworld-transformation-
pipeline) and quarantine monitoring runs outside any pipeline at all, so both
need *_valid and *_quarantined to be real, published Unity Catalog tables,
readable from anywhere via spark.read.table("dev.eduworld.<name>") — not
pipeline-internal objects.

Consumption — Silver reads only from the *_valid tables below, never from
bronze directly. The *_quarantined tables exist to be monitored.

Remediation — a quarantined row is never hand-edited in place. Every
correction re-enters as new data through the normal path: a fresh CDC update
event for CDC sources, a re-exported file for file-based sources, or a
manually curated correction batch for one-off historical fixes that have no
real source to correct.
"""

from pyspark import pipelines as dp
from pyspark.sql.functions import expr
from logic.logic import quarantine_rule

# ---------------------------------------------------------------------------
# bronze_purchases (CDC)
# ---------------------------------------------------------------------------

PURCHASES_RULES = {
    "valid_purchase_id": "after.purchase_id IS NOT NULL",
    "valid_student_ref": "after.student_id IS NOT NULL",
    "valid_total_amount": "(after.total_amount IS NULL OR after.total_amount >= 0)",
}


@dp.table(private=True, partition_cols=["is_quarantined"])
@dp.expect_all(PURCHASES_RULES)
def bronze_purchases_quality_check():
    return spark.readStream.table("bronze_purchases").withColumn(
        "is_quarantined", expr(quarantine_rule(PURCHASES_RULES))
    )


@dp.table(comment="Purchases that passed every structural quality check.")
def bronze_purchases_valid():
    return spark.readStream.table("bronze_purchases_quality_check").filter("is_quarantined = false")


@dp.table(comment="Purchases that failed at least one structural quality check.")
def bronze_purchases_quarantined():
    return spark.readStream.table("bronze_purchases_quality_check").filter("is_quarantined = true")


# ---------------------------------------------------------------------------
# bronze_courses (file-based)
# ---------------------------------------------------------------------------

COURSES_RULES = {
    "valid_course_id": "course_id IS NOT NULL",
    "valid_sku": "sku IS NOT NULL",
    "valid_retail_price": "(retail_price IS NULL OR retail_price > 0)",
}


@dp.table(private=True, partition_cols=["is_quarantined"])
@dp.expect_all(COURSES_RULES)
def bronze_courses_quality_check():
    return spark.readStream.table("bronze_courses").withColumn(
        "is_quarantined", expr(quarantine_rule(COURSES_RULES))
    )


@dp.table(comment="Courses that passed every structural quality check.")
def bronze_courses_valid():
    return spark.readStream.table("bronze_courses_quality_check").filter("is_quarantined = false")


@dp.table(comment="Courses that failed at least one structural quality check.")
def bronze_courses_quarantined():
    return spark.readStream.table("bronze_courses_quality_check").filter("is_quarantined = true")


# ---------------------------------------------------------------------------
# bronze_purchase_items (CDC)
# ---------------------------------------------------------------------------

PURCHASE_ITEMS_RULES = {
    "valid_purchase_item_id": "after.purchase_item_id IS NOT NULL",
    "valid_purchase_ref": "after.purchase_id IS NOT NULL",
    "valid_course_ref": "after.course_id IS NOT NULL",
    "valid_quantity": "(after.quantity IS NULL OR after.quantity > 0)",
}


@dp.table(private=True, partition_cols=["is_quarantined"])
@dp.expect_all(PURCHASE_ITEMS_RULES)
def bronze_purchase_items_quality_check():
    return spark.readStream.table("bronze_purchase_items").withColumn(
        "is_quarantined", expr(quarantine_rule(PURCHASE_ITEMS_RULES))
    )


@dp.table(comment="Purchase items that passed every structural quality check.")
def bronze_purchase_items_valid():
    return spark.readStream.table("bronze_purchase_items_quality_check").filter("is_quarantined = false")


@dp.table(comment="Purchase items that failed at least one structural quality check.")
def bronze_purchase_items_quarantined():
    return spark.readStream.table("bronze_purchase_items_quality_check").filter("is_quarantined = true")


# ---------------------------------------------------------------------------
# bronze_students (CDC)
# ---------------------------------------------------------------------------

STUDENTS_RULES = {
    "valid_student_id": "after.student_id IS NOT NULL",
    "valid_email": "after.email IS NOT NULL",
    "valid_loyalty_tier": "(after.loyalty_tier IS NULL OR after.loyalty_tier IN ('bronze', 'silver', 'gold', 'platinum'))",
}


@dp.table(private=True, partition_cols=["is_quarantined"])
@dp.expect_all(STUDENTS_RULES)
def bronze_students_quality_check():
    return spark.readStream.table("bronze_students").withColumn(
        "is_quarantined", expr(quarantine_rule(STUDENTS_RULES))
    )


@dp.table(comment="Students that passed every structural quality check.")
def bronze_students_valid():
    return spark.readStream.table("bronze_students_quality_check").filter("is_quarantined = false")


@dp.table(comment="Students that failed at least one structural quality check.")
def bronze_students_quarantined():
    return spark.readStream.table("bronze_students_quality_check").filter("is_quarantined = true")


# ---------------------------------------------------------------------------
# bronze_categories (file-based)
# ---------------------------------------------------------------------------

CATEGORIES_RULES = {
    "valid_category_id": "category_id IS NOT NULL",
    "valid_category_name": "category_name IS NOT NULL",
}


@dp.table(private=True, partition_cols=["is_quarantined"])
@dp.expect_all(CATEGORIES_RULES)
def bronze_categories_quality_check():
    return spark.readStream.table("bronze_categories").withColumn(
        "is_quarantined", expr(quarantine_rule(CATEGORIES_RULES))
    )


@dp.table(comment="Categories that passed every structural quality check.")
def bronze_categories_valid():
    return spark.readStream.table("bronze_categories_quality_check").filter("is_quarantined = false")


@dp.table(comment="Categories that failed at least one structural quality check.")
def bronze_categories_quarantined():
    return spark.readStream.table("bronze_categories_quality_check").filter("is_quarantined = true")


# ---------------------------------------------------------------------------
# bronze_clickstream (file-based)
# ---------------------------------------------------------------------------

CLICKSTREAM_RULES = {
    "valid_event_id": "event_id IS NOT NULL",
    "valid_event_type": "event_type IS NOT NULL",
    "valid_event_timestamp": "event_timestamp IS NOT NULL",
}


@dp.table(private=True, partition_cols=["is_quarantined"])
@dp.expect_all(CLICKSTREAM_RULES)
def bronze_clickstream_quality_check():
    return spark.readStream.table("bronze_clickstream").withColumn(
        "is_quarantined", expr(quarantine_rule(CLICKSTREAM_RULES))
    )


@dp.table(comment="Clickstream events that passed every structural quality check.")
def bronze_clickstream_valid():
    return spark.readStream.table("bronze_clickstream_quality_check").filter("is_quarantined = false")


@dp.table(comment="Clickstream events that failed at least one structural quality check.")
def bronze_clickstream_quarantined():
    return spark.readStream.table("bronze_clickstream_quality_check").filter("is_quarantined = true")
