# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC #### DQ Dashboard — View Setup
# MAGIC Run once per environment (dev, uat/prod). Creates the 3 views backing the DQ dashboard,
# MAGIC scoped to the given `catalog`.

# COMMAND ----------

dbutils.widgets.text("catalog", "dev", "Target catalog")
catalog = dbutils.widgets.get("catalog")

# COMMAND ----------

# MAGIC %md
# MAGIC #### Bronze and Silver Layer Expectations
# MAGIC Same query shape covers both layers. 

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE VIEW {catalog}.eduworld.dq_expectations_history AS
SELECT
  origin.pipeline_name,
  origin.flow_name AS table_name,
  timestamp,
  exp.col.name AS rule_name,
  exp.col.dataset,
  exp.col.passed_records,
  exp.col.failed_records,
  ROUND(exp.col.failed_records / NULLIF(exp.col.passed_records + exp.col.failed_records, 0) * 100, 2) AS failure_rate_pct
FROM {catalog}.eduworld.ingestion_event_log_raw
CROSS JOIN LATERAL EXPLODE(
  FROM_JSON(details:flow_progress.data_quality.expectations,
    'array<struct<name:string, dataset:string, passed_records:int, failed_records:int>>')
) AS exp
WHERE event_type = 'flow_progress'

UNION ALL

SELECT
  origin.pipeline_name,
  origin.flow_name AS table_name,
  timestamp,
  exp.col.name AS rule_name,
  exp.col.dataset,
  exp.col.passed_records,
  exp.col.failed_records,
  ROUND(exp.col.failed_records / NULLIF(exp.col.passed_records + exp.col.failed_records, 0) * 100, 2) AS failure_rate_pct
FROM {catalog}.eduworld.transformation_event_log_raw
CROSS JOIN LATERAL EXPLODE(
  FROM_JSON(details:flow_progress.data_quality.expectations,
    'array<struct<name:string, dataset:string, passed_records:int, failed_records:int>>')
) AS exp
WHERE event_type = 'flow_progress'
""")

print(f"Created {catalog}.stepright.dq_expectations_history")

# COMMAND ----------

# MAGIC %md
# MAGIC ####Quarantine-table monitoring
# MAGIC Direct row-count queries against the tables —
# MAGIC these tables exist independently of any single pipeline run.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE VIEW {catalog}.eduworld.dq_quarantine_counts AS
SELECT 'bronze_purchases' AS source, COUNT(*) AS quarantined_count, current_timestamp() AS checked_at FROM {catalog}.eduworld.bronze_purchases_quarantined
UNION ALL SELECT 'bronze_purchase_items', COUNT(*), current_timestamp() FROM {catalog}.eduworld.bronze_purchase_items_quarantined
UNION ALL SELECT 'bronze_students', COUNT(*), current_timestamp() FROM {catalog}.eduworld.bronze_students_quarantined
UNION ALL SELECT 'bronze_courses', COUNT(*), current_timestamp() FROM {catalog}.eduworld.bronze_courses_quarantined
UNION ALL SELECT 'bronze_categories', COUNT(*), current_timestamp() FROM {catalog}.eduworld.bronze_categories_quarantined
UNION ALL SELECT 'bronze_clickstream', COUNT(*), current_timestamp() FROM {catalog}.eduworld.bronze_clickstream_quarantined
UNION ALL SELECT 'silver_purchase_items', COUNT(*), current_timestamp() FROM {catalog}.eduworld.silver_purchase_items_quarantined
""")

print(f"Created {catalog}.eduworld.dq_quarantine_counts")

# COMMAND ----------

# MAGIC %md
# MAGIC ####Referential integrity
# MAGIC No formal FK constraint exists anywhere in this project. Every query
# MAGIC follows the same two rules: filter an SCD Type 2 parent to its current row,
# MAGIC exclude NULLs on nullable (clickstream) columns.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE VIEW {catalog}.eduworld.dq_referential_integrity AS
SELECT 'purchases_to_students' AS relationship, COUNT(*) AS orphaned_count, current_timestamp() AS checked_at
FROM {catalog}.eduworld.silver_purchases p
WHERE NOT EXISTS (SELECT 1 FROM {catalog}.eduworld.silver_students s WHERE s.student_id = p.student_id AND s.__END_AT IS NULL)

UNION ALL
SELECT 'purchase_items_to_purchases', COUNT(*), current_timestamp()
FROM {catalog}.eduworld.silver_purchase_items pi
WHERE NOT EXISTS (SELECT 1 FROM {catalog}.eduworld.silver_purchases p WHERE p.purchase_id = pi.purchase_id AND p.__END_AT IS NULL)

UNION ALL
SELECT 'purchase_items_to_products', COUNT(*), current_timestamp()
FROM {catalog}.eduworld.silver_purchase_items pi
WHERE NOT EXISTS (SELECT 1 FROM {catalog}.eduworld.silver_courses c WHERE c.course_id = pi.course_id)

UNION ALL
SELECT 'courses_to_categories', COUNT(*), current_timestamp()
FROM {catalog}.eduworld.silver_courses c
WHERE NOT EXISTS (SELECT 1 FROM {catalog}.eduworld.silver_categories ct WHERE ct.category_id = c.category_id)

UNION ALL
SELECT 'clickstream_to_courses', COUNT(*), current_timestamp()
FROM {catalog}.eduworld.silver_clickstream cs
WHERE cs.course_id IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM {catalog}.eduworld.silver_courses c WHERE c.course_id = cs.course_id)

UNION ALL
SELECT 'clickstream_to_students', COUNT(*), current_timestamp()
FROM {catalog}.eduworld.silver_clickstream cs
WHERE cs.student_id IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM {catalog}.eduworld.silver_students s WHERE s.student_id = cs.student_id AND s.__END_AT IS NULL)

UNION ALL
SELECT 'clickstream_to_purchases', COUNT(*), current_timestamp()
FROM {catalog}.eduworld.silver_clickstream cs
WHERE cs.purchase_id IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM {catalog}.eduworld.silver_purchases p WHERE p.purchase_id = cs.purchase_id AND p.__END_AT IS NULL)
""")

print(f"Created {catalog}.eduworld.dq_referential_integrity")
