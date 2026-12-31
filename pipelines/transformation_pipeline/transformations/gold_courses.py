"""
Gold layer — gold_courses

Ranks courses by popularity using silver_purchase_items as the demand signal,
joined to silver_courses for the course attributes. Every input is filtered to
its current row first, exactly as in the other gold tables, so a course's rank
reflects the present state of the data rather than its accumulated history.
"""

from pyspark import pipelines as dp
from logic.logic import compute_courses


@dp.materialized_view(
    name="gold_courses",
    comment="Top courses",
)
def gold_courses():
    return compute_courses(
        purchase_items_df=spark.read.table("silver_purchase_items"),
        courses_df=spark.read.table("silver_courses"),
    )