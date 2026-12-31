"""
# EduWorld — Post-Run Health Report
#
# This script is the last task in eduworld-orchestration-job, firing once the
# transformation stage has finished. It emits a compact digest of the run:
# total rows per table in each of the bronze, silver, and gold layers, along
# with the live count for every quarantine table pair.
#
# Intentionally narrow in purpose: it's a simple snapshot tied to a single run,
# surfaced in the job's output log. The point is immediacy — anyone checking
# the log right after a run can see at a glance whether the pipeline looked
# healthy, without opening any dashboards or running ad-hoc queries.
#
# Execution notes:
#   - It runs as a spark_python_task, so the `spark` session is pre-injected
#     as a global — identical ergonomics to a notebook cell.
#   - Inputs come in through sys.argv (command-line arguments). 
"""

import sys
from datetime import datetime, timezone
 
 
def get_arg(name: str, default: str) -> str:
    prefix = f"--{name}="
    for arg in sys.argv[1:]:
        if arg.startswith(prefix):
            return arg[len(prefix):]
    return default
 
 
catalog = get_arg("catalog", "dev")
run_date = get_arg("run_date", datetime.now(timezone.utc).date().isoformat())
 
BRONZE_TABLES = [
    "bronze_purchases", "bronze_purchase_items", "bronze_students",
    "bronze_courses", "bronze_categories", "bronze_clickstream",
]
SILVER_TABLES = [
    "silver_purchases", "silver_students", "silver_purchase_items",
    "silver_courses", "silver_categories", "silver_clickstream",
]
GOLD_TABLES = [
    "gold_revenue", "gold_students", "gold_courses",
    "gold_referrers",
]
 
# Bronze only. _ingested_at is genuine processing time — stamped when Bronze
# actually wrote the row. 
DATE_COLUMNS = {
    "bronze_purchases": ("_ingested_at", "timestamp"),
    "bronze_purchase_items": ("_ingested_at", "timestamp"),
    "bronze_students": ("_ingested_at", "timestamp"),
    "bronze_courses": ("_ingested_at", "timestamp"),
    "bronze_categories": ("_ingested_at", "timestamp"),
    "bronze_clickstream": ("_ingested_at", "timestamp"),
}
 
# Bronze quarantine pairs — date-scoped, genuine processing time.
BRONZE_QUARANTINE_PAIRS = [
    ("bronze_orders_valid", "bronze_purchases_quarantined", "_ingested_at", "timestamp"),
    ("bronze_purchase_items_valid", "bronze_purchase_items_quarantined", "_ingested_at", "timestamp"),
    ("bronze_students_valid", "bronze_students_quarantined", "_ingested_at", "timestamp"),
    ("bronze_courses_valid", "bronze_courses_quarantined", "_ingested_at", "timestamp"),
    ("bronze_categories_valid", "bronze_categories_quarantined", "_ingested_at", "timestamp"),
    ("bronze_clickstream_valid", "bronze_clickstream_quarantined", "_ingested_at", "timestamp"),
]
 
# Silver quarantine pairs — total only.
SILVER_QUARANTINE_PAIRS = [
    ("silver_purchase_items", "silver_purchase_items_quarantined"),
]
 
 
def date_filter(date_column: str, date_column_kind: str) -> str:
    if date_column_kind == "epoch_ms":
        return f"date(from_unixtime({date_column} / 1000)) = '{run_date}'"
    return f"date({date_column}) = '{run_date}'"
 
 
def count_table(name: str, today_only: bool = False) -> int:
    try:
        df = spark.table(f"{catalog}.eduworld.{name}")
        if today_only and name in DATE_COLUMNS:
            col, kind = DATE_COLUMNS[name]
            df = df.filter(date_filter(col, kind))
        return df.count()
    except Exception:
        return -1  # table missing or unreadable — surfaced as -1, not a crash
 
 
def fmt(count: int) -> str:
    return str(count) if count >= 0 else "ERROR"
 
 
def print_section(title: str, tables: list[str], show_today: bool) -> None:
    print(f"\n{title}:")
    for t in tables:
        total = count_table(t)
        if show_today and t in DATE_COLUMNS:
            today = count_table(t, today_only=True)
            print(f"  {t:<32} total={fmt(total):<8} today={fmt(today)}")
        else:
            print(f"  {t:<32} total={fmt(total)}")
 
 
print(f"=== EduWorld Run Summary — catalog={catalog}, run_date={run_date} ===")
 
print_section("Bronze", BRONZE_TABLES, show_today=True)
print_section("Silver", SILVER_TABLES, show_today=False)  
print_section("Gold", GOLD_TABLES, show_today=False)  
 
print("\nQuarantine — Bronze (scoped to run_date):")
for valid_table, quarantined_table, date_column, date_kind in BRONZE_QUARANTINE_PAIRS:
    filter_expr = date_filter(date_column, date_kind)
    try:
        valid_today = spark.table(f"{catalog}.eduworld.{valid_table}").filter(filter_expr).count()
        quarantined_today = spark.table(f"{catalog}.eduworld.{quarantined_table}").filter(filter_expr).count()
        total_today = valid_today + quarantined_today
        rate = (quarantined_today / total_today) if total_today > 0 else 0.0
        print(f"  {quarantined_table:<32} {quarantined_today} quarantined of {total_today} today ({rate:.1%})")
    except Exception:
        print(f"  {quarantined_table:<32} ERROR")
 
print("\nQuarantine — Silver (total, not date-scoped — no processing-time column):")
for valid_table, quarantined_table in SILVER_QUARANTINE_PAIRS:
    try:
        valid_total = spark.table(f"{catalog}.eduworld.{valid_table}").count()
        quarantined_total = spark.table(f"{catalog}.eduworld.{quarantined_table}").count()
        total = valid_total + quarantined_total
        rate = (quarantined_total / total) if total > 0 else 0.0
        print(f"  {quarantined_table:<32} {quarantined_total} quarantined of {total} total ({rate:.1%})")
    except Exception:
        print(f"  {quarantined_table:<32} ERROR")

