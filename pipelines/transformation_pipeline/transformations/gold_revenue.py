"""
Gold — gold_daily_revenue: daily revenue sliced by category and course.

Why three revenue columns: gross_revenue, total_discount, and net_revenue are
kept distinct and explicit. A single blended "total_revenue" would hide the
choice between gross and net, so we never make it for the reader. Because
discounts are captured once per purchase rather than per line item, the
purchase-level discount is spread over that purchase's items according to
each item's fraction of the purchase subtotal — that is what makes a correct
net figure at category level possible.

Which silvers are current: silver_purchases tracks history (SCD Type 2), so
reading it means keeping only live rows — __END_AT IS NULL — before any
join or aggregate. silver_purchase_items, silver_courses, and
silver_categories carry only current state (SCD Type 1): no history columns,
no filtering needed.

Two defensive touches: coalesce(discount_amount, 0) stops an absent discount
from wiping out net revenue for every item in that purchase, and
to_date(purchase_date) drops the time-of-day that Silver keeps, leaving just
the calendar day that a "by day" rollup groups on.
"""

from pyspark import pipelines as dp
from logic.logic import compute_daily_revenue

@dp.materialized_view(
    name="gold_daily_revenue",
    comment="Revenue by day and category — gross, discount, and net reported separately.",    
)
def gold_daily_revenue():    
    return compute_daily_revenue(
        purchase_items_df=spark.read.table("silver_purchase_items"),
        purchases_df=spark.read.table("silver_purchases"),
        courses_df=spark.read.table("silver_courses"),
        categories_df=spark.read.table("silver_categories"),
    )

