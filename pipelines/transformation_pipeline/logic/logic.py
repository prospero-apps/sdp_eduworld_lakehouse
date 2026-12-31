# Functions defined here contain the logic for the SDP code in the transformation pipeline.

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, sum as _sum, to_date, coalesce, lit, when, count, max as _max, datediff
from datetime import date

def compute_daily_revenue(
    purchase_items_df: DataFrame,
    purchases_df: DataFrame,
    courses_df: DataFrame,
    categories_df: DataFrame,
)-> DataFrame:
    purchases_current = purchases_df.filter(col("__END_AT").isNull())
    
    purchase_subtotals = (
        purchase_items_df.groupBy("purchase_id")
        .agg(_sum("line_total").alias("purchase_subtotal"))
    )

    items_with_discount = (
        purchase_items_df
        .join(purchases_current, "purchase_id")
        .join(purchase_subtotals, "purchase_id")
        .withColumn("purchase_discount", coalesce(col("discount_amount"), lit(0.0)))
        .withColumn(
            "allocated_discount",
            when(col("purchase_subtotal") > 0, col("line_total") / col("purchase_subtotal") * col("purchase_discount"))
            .otherwise(lit(0.0)),
        )
    )

    return (
        items_with_discount
        .join(courses_df, "course_id")
        .join(categories_df, "category_id")
        .groupBy(
            to_date(col("purchase_date")).alias("revenue_date"),
            col("category_name"),
            col("course_name"),
        )
        .agg(
            _sum("line_total").alias("gross_revenue"),
            _sum("allocated_discount").alias("total_discount"),
            (_sum("line_total") - _sum("allocated_discount")).alias("net_revenue"),
        )
    )

def compute_students(
    students_df: DataFrame,
    purchases_df: DataFrame,
    as_of_date: date,
) -> DataFrame:
    students_current = students_df.filter(col("__END_AT").isNull())
    purchases_current = purchases_df.filter(col("__END_AT").isNull())

    purchase_summary = (
        purchases_current
        .groupBy("student_id")
        .agg(
            _sum("total_amount").alias("lifetime_value"),
            count("purchase_id").alias("purchase_count"),
            _max("purchase_date").alias("last_purchase_date"),
        )
    )

    return (
        students_current
        .join(purchase_summary, "student_id", "left")
        .withColumn(
            "days_since_last_purchase",
            datediff(lit(as_of_date), to_date(col("last_purchase_date"))),
        )
        .select(
            "student_id", "first_name", "last_name", "loyalty_tier",
            "lifetime_value", "purchase_count", "last_purchase_date", "days_since_last_purchase",
        )
    )


def compute_courses(
    purchase_items_df: DataFrame,
    courses_df: DataFrame,
) -> DataFrame:
    sales = (
        purchase_items_df
        .groupBy("course_id")
        .agg(
            _sum("quantity").alias("units_sold"),
            _sum("line_total").alias("revenue"),
        )
    ) 

    return (
        courses_df
        .join(sales, "course_id", "left")
        .select("course_id", "course_name", "instructor", "units_sold", "revenue")
    )


def compute_referrers(clickstream_df: DataFrame) -> DataFrame:
    session_outcomes = (
        clickstream_df
        .groupBy("session_id", "referrer")
        .agg(
            _max(when(col("event_type") == "purchase", 1).otherwise(0)).alias("converted")
        )
    )

    return (
        session_outcomes
        .groupBy("referrer")
        .agg(
            count("session_id").alias("total_sessions"),
            _sum("converted").alias("converted_sessions"),
        )
        .withColumn("conversion_rate", col("converted_sessions") / col("total_sessions"))
    )