"""
Gold layer — gold_students

Both silver_students and silver_purchases are history-bearing tables, so the
very first step collapses each one to its latest row only — nothing downstream
ever sees a superseded record.

The churn signal stays descriptive rather than predictive: days_since_last_purchase
is a plain figure a stakeholder can interpret and act on directly, instead of a
model score they would simply have to take on faith.

as_of_date must be passed in as an argument — this function never reaches for
current_date() on its own. That rule is about more than style: any function that
reads the clock internally surrenders determinism, and an identical test can
succeed one day and break the next, because what counts as "correct" drifts
along with the calendar.
"""

from datetime import timezone, datetime
from pyspark import pipelines as dp
from logic.logic import compute_students


@dp.materialized_view(
    name="gold_students",
    comment="Lifetime value, purchase frequency, and a descriptive churn signal.",
)
def gold_students():
    return compute_students(
        students_df=spark.read.table("silver_students"),
        purchases_df=spark.read.table("silver_purchases"),
        as_of_date=datetime.now(timezone.utc).date(),
    )
