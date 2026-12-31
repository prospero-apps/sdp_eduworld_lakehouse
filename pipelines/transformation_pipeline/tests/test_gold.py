"""
Unit tests — Gold: testing compute_daily_revenue, compute_students,
gold_courses, compute_referrers. 

All fixtures are small and hand-written inline in each test — no external
files or generators. Results are compared with
pyspark.testing.utils.assertDataFrameEqual, PySpark's built-in DataFrame
equality checker (Spark 3.5+, no extra install).
"""

from datetime import date, datetime

import pytest
from pyspark.testing.utils import assertDataFrameEqual

from logic import compute_daily_revenue, compute_students, compute_courses, compute_referrers

# ---------------------------------------------------------------------------
# compute_daily_revenue
# ---------------------------------------------------------------------------

def test_daily_revenue_allocates_discount_proportionally_and_filters_scd2(local_spark):
    categories_df = local_spark.createDataFrame(
        [("CAT1", "Category1"), ("CAT2", "Category2")],
        schema="category_id string, category_name string",
    )
    courses_df = local_spark.createDataFrame(
        [("C1", "Course1", "CAT1"), ("C2", "Course2", "CAT2")],
        schema="course_id string, course_name string, category_id string",
    )

    purchases_df = local_spark.createDataFrame(
        [
            ("P1", "2026-07-10", 10.0, None),
            # A SUPERSEDED version of the same order, with a deliberately wrong
            # discount, to prove the SCD2 filter excludes it. If this leaked
            # through, the test's expected totals below would be wrong.
            ("P1", "2026-07-10", 999.0, "2026-07-09T00:00:00"),
            # O2 has no discount at all — proves coalesce(discount_amount, 0).
            ("P2", "2026-07-10", None, None),
        ],
        schema="purchase_id string, purchase_date string, discount_amount double, __END_AT string",
    )

    purchase_items_df = local_spark.createDataFrame(
        [
            ("I1", "P1", "C1", 60.0),
            ("I2", "P1", "C2", 40.0),
            ("I3", "P2", "C1", 50.0),
        ],
        schema="purchase_item_id string, purchase_id string, course_id string, line_total double",
    )

    result = compute_daily_revenue(purchase_items_df, purchases_df, courses_df, categories_df )

    expected = local_spark.createDataFrame(
        [
            (date(2026, 7, 10), "Category1", "Course1", 110.0, 6.0, 104.0),
            (date(2026, 7, 10), "Category2", "Course2", 40.0, 4.0, 36.0),
        ],
        schema="revenue_date date, category_name string, course_name string, "
        "gross_revenue double, total_discount double, net_revenue double",
    )

    assertDataFrameEqual(result, expected, checkRowOrder=False, rtol=1e-4)


def test_daily_revenue_guards_against_zero_order_subtotal(local_spark):
    # A fully-computed line item: line_total = 0, but a discount is still present
    # on the order. order_subtotal ends up 0 — the guard clause must return 0
    # allocated_discount here, not raise a division-by-zero error.
    categories_df = local_spark.createDataFrame(
        [("CAT1", "Category1")], schema="category_id string, category_name string"
    )
    courses_df = local_spark.createDataFrame(
        [("C1", "Course1", "CAT1")], schema="course_id string, course_name string, category_id string"
    )
    purchases_df = local_spark.createDataFrame(
        [("P1", "2026-07-10", 5.0, None)],
        schema="purchase_id string, purchase_date string, discount_amount double, __END_AT string",
    )
    purchase_items_df = local_spark.createDataFrame(
        [("I1", "P1", "C1", 0.0)],
        schema="purchase_item_id string, purchase_id string, course_id string, line_total double",
    )

    result = compute_daily_revenue(purchase_items_df, purchases_df, courses_df, categories_df)

    expected = local_spark.createDataFrame(
        [(date(2026, 7, 10), "Category1", "Course1", 0.0, 0.0, 0.0)],
        schema="revenue_date date, category_name string, course_name string, "
        "gross_revenue double, total_discount double, net_revenue double",
    )

    assertDataFrameEqual(result, expected, checkRowOrder=False, rtol=1e-4)

# ---------------------------------------------------------------------------
# compute_students
# ---------------------------------------------------------------------------

def test_compute_students_is_deterministic_given_a_fixed_as_of_date(local_spark):
    students_df = local_spark.createDataFrame(
        [
            # Current version — this is the one that should be used.
            ("S1", "Ben", "Watson", "gold", None),
            # A superseded version, with a DIFFERENT tier, proving the SCD2
            # filter excludes it — if it leaked through, this test could pick
            # up "bronze" instead of "gold" depending on row order.
            ("S1", "Ben", "Watson", "bronze", "2026-06-01T00:00:00"),
        ],
        schema="student_id string, first_name string, last_name string, loyalty_tier string, __END_AT string",
    )

    purchases_df = local_spark.createDataFrame(
        [
            ("P1", "S1", 100.0, "2026-06-15", None),
            ("P2", "S1", 50.0, "2026-07-10", None),  # most recent order
        ],
        schema="purchase_id string, student_id string, total_amount double, purchase_date string, __END_AT string",
    )

    # The same input always produces the same output, 
    # regardless of what day this test actually runs.
    result = compute_students(students_df, purchases_df, as_of_date=date(2026, 7, 20))

    expected = local_spark.createDataFrame(
        [("S1", "Ben", "Watson", "gold", 150.0, 2, "2026-07-10", 10)],
        schema="student_id string, first_name string, last_name string, loyalty_tier string, "
        "lifetime_value double, purchase_count long, last_purchase_date string, days_since_last_purchase int",
    )

    assertDataFrameEqual(result, expected, checkRowOrder=False, rtol=1e-4)

# ---------------------------------------------------------------------------
# compute_courses
# ---------------------------------------------------------------------------

def test_course_performance_latest_snapshot_and_null_safety(local_spark):
    courses_df = local_spark.createDataFrame(
        [
            ("C1", "Course1", "Instructor1"),  
            ("C2", "Course2", "Instructor2"), 
            ("C3", "Course3", "Instructor3"),  
        ],
        schema="course_id string, course_name string, instructor string",
    )

    purchase_items_df = local_spark.createDataFrame(
        [("I1", "P1", "C1", 1, 30.0), ("I2", "P2", "C3", 1, 90.0)],
        schema="purchase_item_id string, purchase_id string, course_id string, quantity int, line_total double",
    )

    result = compute_courses(purchase_items_df, courses_df)

    expected = local_spark.createDataFrame(
        [
            ("C1", "Course1", "Instructor1", 1, 30.0),
            ("C2", "Course2", "Instructor2", None, None),
            ("C3", "Course3", "Instructor3", 1, 90.0),
        ],
        schema="course_id string, course_name string, instructor string, units_sold long, revenue double"
    )

    assertDataFrameEqual(result, expected, checkRowOrder=False, rtol=1e-4)



# ---------------------------------------------------------------------------
# compute_referrers
# ---------------------------------------------------------------------------

def test_compute_referrers_counts_anonymous_sessions(local_spark):
    # Two sessions on "google": one converts (has a purchase event), one
    # doesn't. One anonymous session (no customer_id at all, which the
    # clickstream schema allows) on "direct" that also converts — proves
    # anonymity has no bearing on whether a session counts.
    clickstream_df = local_spark.createDataFrame(
        [
            ("S1", "google", "course_view"),
            ("S1", "google", "purchase"),
            ("S2", "google", "course_view"),  # never converts
            ("S3", "direct", "purchase"),     # anonymous session, still counts
        ],
        schema="session_id string, referrer string, event_type string",
    )

    result = compute_referrers(clickstream_df)

    expected = local_spark.createDataFrame(
        [
            ("google", 2, 1, 0.5),
            ("direct", 1, 1, 1.0),
        ],
        schema="referrer string, total_sessions long, converted_sessions long, conversion_rate double",
    )

    assertDataFrameEqual(result, expected, checkRowOrder=False, rtol=1e-4)













