"""
Gold layer — gold_referrers

Measures conversion rate by referring channel, built solely from
silver_clickstream and deliberately including anonymous sessions — a visitor
who arrives without an account still counts toward the denominator, so the
rate reflects true traffic quality rather than only logged-in users.
"""

from pyspark import pipelines as dp
from logic.logic import compute_referrers


@dp.materialized_view(
    name="gold_referrers",
    comment="Conversion rate by channel, including anonymous sessions",
)
def gold_referrers():
    return compute_referrers(spark.read.table("silver_clickstream"))