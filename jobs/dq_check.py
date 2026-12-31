# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC #### DQ Gate — Between Ingestion and Transformation
# MAGIC
# MAGIC Second step of `eduworld-orchestration-job`: fires after ingestion, halts before
# MAGIC transformation. Unlike the row-level Bronze/Silver quality rules (which merely
# MAGIC quarantine bad records and never block anything), this is a **run-level
# MAGIC soundness check** — its question is "is today's whole batch fit to build on?",
# MAGIC not "is this particular row trustworthy?"
# MAGIC
# MAGIC It performs two checks, both scoped strictly to `run_date`:
# MAGIC
# MAGIC 1. **Freshness:** every bronze table must contain at least one row ingested on
# MAGIC    `run_date`.
# MAGIC 2. **Catastrophe detection:** the quarantine ratio for each bronze
# MAGIC    valid/quarantine pair, measured over `run_date`'s rows only, must stay under
# MAGIC    a deliberately crude 50% ceiling. This is a circuit breaker for "today's
# MAGIC    batch is badly broken" — not a substitute for genuine DQ reporting.
# MAGIC
# MAGIC Failing either check raises an exception, which fails this task. Since dependent
# MAGIC tasks run only when their upstream succeeds, transformation never launches —
# MAGIC nothing downstream can silently proceed atop a corrupt run.

# COMMAND ----------

from datetime import datetime, timezone

dbutils.widgets.text("catalog", "dev", "Target catalog")
dbutils.widgets.text("run_date", datetime.now(timezone.utc).date().isoformat(), "Run date (YYYY-MM-DD)")

catalog = dbutils.widgets.get("catalog")
run_date = dbutils.widgets.get("run_date")

# COMMAND ----------

BRONZE_TABLES = [
    "bronze_purchases", "bronze_purchase_items", "bronze_students",
    "bronze_courses", "bronze_categories", "bronze_clickstream",
]

QUARANTINE_PAIRS = [
    ("bronze_purchases_valid", "bronze_purchases_quarantined"),
    ("bronze_purchase_items_valid", "bronze_purchase_items_quarantined"),
    ("bronze_students_valid", "bronze_students_quarantined"),
    ("bronze_courses_valid", "bronze_courses_quarantined"),
    ("bronze_categories_valid", "bronze_categories_quarantined"),
    ("bronze_clickstream_valid", "bronze_clickstream_quarantined"),
]

QUARANTINE_RATE_THRESHOLD = 0.5  


def date_filter() -> str:
    """Every table this notebook checks is Bronze — _ingested_at is always 
    a real timestamp column here."""
    return f"date(_ingested_at) = '{run_date}'"


# COMMAND ----------

failures = []

for table in BRONZE_TABLES:
    count = spark.table(f"{catalog}.eduworld.{table}") \
        .filter(date_filter()) \
        .count()
    if count == 0:
        failures.append(f"{table} has zero rows for run_date={run_date} — ingestion may have failed silently.")

for valid_table, quarantined_table in QUARANTINE_PAIRS:
    filter_expr = date_filter()
    valid_count = spark.table(f"{catalog}.eduworld.{valid_table}").filter(filter_expr).count()
    quarantined_count = spark.table(f"{catalog}.eduworld.{quarantined_table}").filter(filter_expr).count()
    total = valid_count + quarantined_count
    if total > 0:
        rate = quarantined_count / total
        if rate > QUARANTINE_RATE_THRESHOLD:
            failures.append(
                f"{quarantined_table} quarantine rate for run_date={run_date} is {rate:.0%} "
                f"(threshold {QUARANTINE_RATE_THRESHOLD:.0%}) — {quarantined_count} of {total} rows."
            )

# COMMAND ----------

if failures:
    message = f"DQ gate failed for run_date={run_date}:\n" + "\n".join(f"  - {f}" for f in failures)
    print(message)
    raise Exception(message)

print(f"DQ gate passed for run_date={run_date} — {len(BRONZE_TABLES)} bronze tables checked, "
      f"{len(QUARANTINE_PAIRS)} quarantine pairs within threshold.")
