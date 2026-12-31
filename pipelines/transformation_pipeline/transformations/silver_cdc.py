"""
Silver layer — CDC sources: purchases, students (SCD2), purchase_items (SCD1).

Consumes the *_valid tables produced by the ingestion pipeline.

AUTO CDC replaces hand-written merges: sequencing, dedup, late-arriving
events, and SCD bookkeeping are handled declaratively.

purchases and students get SCD2 because status progression and loyalty-tier
moves answer real business questions; we don't need a purchase line's history.

Casting: purchase_date, updated_at, date_of_birth, registration_date
leave bronze as StringType — bronze is intentionally permissive, and Silver
is where real types get enforced.

Business rules are report-only, set through create_streaming_table's
expect_all — verified to cover records from create_auto_cdc_flow, not just
append_flow. Each rule needs the whole flattened row, which is why they
belong here, not Bronze.

Single exception: purchase_items is actually quarantined, mirroring Bronze's
split — line_total != unit_price is a wrong value heading into a Gold SUM(),
not a missing one Gold can absorb.

Primary key (purchase_items): set with schema= on the final clean
silver_purchase_items table instead of ALTER TABLE, which pipeline-managed
streaming tables don't support. No foreign keys are declared anywhere in
this project; every relationship is watched via anti-join.
"""

from pyspark import pipelines as dp
from pyspark.sql.functions import col, expr

from utilities.helpers import bronze_table

# ---------------------------------------------------------------------------
# purchases — SCD Type 2, report-only business rules
# ---------------------------------------------------------------------------

PURCHASES_RULES = {
    "valid_purchase_status": "purchase_status IN ('pending','delivered','canceled','returned')",
    "discount_consistency": "(discount_code IS NULL AND discount_amount IS NULL) "
    "OR (discount_code IS NOT NULL AND discount_amount IS NOT NULL AND discount_amount > 0)",
}


@dp.view
def purchases_change_feed():
    return (
        spark.readStream.table(bronze_table("bronze_purchases_valid"))
        .filter(col("after").isNotNull())
        .select("after.*", "op", "ts_ms")
        .withColumn("purchase_date", col("purchase_date").cast("timestamp"))
        .withColumn("updated_at", col("updated_at").cast("timestamp"))
    )


dp.create_streaming_table(
    name="silver_purchases",
    comment="Purchases, SCD Type 2 — full history of status changes over time.",
    expect_all=PURCHASES_RULES,
)

dp.create_auto_cdc_flow(
    target="silver_purchases",
    source="purchases_change_feed",
    keys=["purchase_id"],
    sequence_by="ts_ms",
    stored_as_scd_type=2,
    ignore_null_updates=True,
    except_column_list= ["op"]
)


# ---------------------------------------------------------------------------
# students — SCD Type 2, report-only business rules
# ---------------------------------------------------------------------------

STUDENTS_RULES = {
    "valid_loyalty_tier": "loyalty_tier IN ('bronze','silver','gold','platinum')",
    "registration_not_future": "registration_date <= current_timestamp()",
    "student_min_age": "months_between(current_date(), date_of_birth) >= 18 * 12",
}


@dp.view
def students_change_feed():
    return (
        spark.readStream.table(bronze_table("bronze_students_valid"))
        .filter(col("after").isNotNull())
        .select("after.*", "op", "ts_ms")
        .withColumn("date_of_birth", col("date_of_birth").cast("date"))
        .withColumn("registration_date", col("registration_date").cast("timestamp"))
        .withColumn("updated_at", col("updated_at").cast("timestamp"))
    )


dp.create_streaming_table(
    name="silver_students",
    comment="Students, SCD Type 2 — full history of profile and loyalty-tier changes.",
    expect_all=STUDENTS_RULES,
)

dp.create_auto_cdc_flow(
    target="silver_students",
    source="students_change_feed",
    keys=["student_id"],
    sequence_by="ts_ms",
    stored_as_scd_type=2,
    ignore_null_updates=True,
    except_column_list= ["op"]
)


# ---------------------------------------------------------------------------
# purchase_items — SCD Type 1, MIXED handling: report-only + one quarantined rule
# ---------------------------------------------------------------------------

PURCHASE_ITEMS_RULES = {
    "return_has_reason": "NOT (return_requested = true AND return_reason IS NULL)",
    "line_total_matches": "line_total = unit_price",
}

PURCHASE_ITEMS_QUARANTINE_RULE = "NOT (line_total_matches)"


@dp.view
def purchase_items_change_feed():
    return (
        spark.readStream.table(bronze_table("bronze_purchase_items_valid"))
        .filter(col("after").isNotNull())
        .select("after.*", "op", "ts_ms")
    )


dp.create_streaming_table(
    name="silver_purchase_items_all",
    comment="Purchase items, unfiltered — every row, good and bad line_total alike.",
    expect_all=PURCHASE_ITEMS_RULES,
)

dp.create_auto_cdc_flow(
    target="silver_purchase_items_all",
    source="purchase_items_change_feed",
    keys=["purchase_item_id"],
    sequence_by="ts_ms",
    stored_as_scd_type=1,
    except_column_list= ["op"]
)

@dp.table(private=True)
def silver_purchase_items_quality_check():
    return (
        spark.readStream.table("silver_purchase_items_all")
        .withColumn("line_total_matches", expr(PURCHASE_ITEMS_RULES["line_total_matches"]))
        .withColumn("is_quarantined", expr(f"NOT ({PURCHASE_ITEMS_RULES['line_total_matches']})"))
    )

@dp.table(
    name="silver_purchase_items",
    comment="Purchase items, current state, line_total verified.",
    schema="""
        purchase_item_id STRING NOT NULL,
        purchase_id STRING,
        course_id STRING,
        sku STRING,
        quantity LONG,
        unit_price DOUBLE,
        line_total DOUBLE,
        return_requested BOOLEAN,
        return_reason STRING,
        op STRING,
        ts_ms LONG,
        CONSTRAINT pk_silver_purchase_items PRIMARY KEY (purchase_item_id)
    """,
)
def silver_purchase_items():
    return (
        spark.read.table("silver_purchase_items_quality_check")
        .filter("is_quarantined = false")
        .drop("line_total_matches", "is_quarantined")
    )


@dp.table(
    name="silver_purchase_items_quarantined",
    comment="Purchase items where line_total didn't match unit_price.",
)
def silver_purchase_items_quarantined():
    return (
        spark.read.table("silver_purchase_items_quality_check")
        .filter("is_quarantined = true")
        .drop("line_total_matches", "is_quarantined")
    )