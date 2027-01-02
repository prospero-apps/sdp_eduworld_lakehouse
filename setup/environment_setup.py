# Databricks notebook source
# MAGIC %md
# MAGIC # Environment Setup
# MAGIC
# MAGIC Here, we: 
# MAGIC - create the `<catalog>` catalog, the `<catalog>.eduworld` schema, and the `landing` volume with its internal hierarchy
# MAGIC - scaffold the GitHub folder using terminal commands
# MAGIC - temporarily add a `.gitkeep` file to all empty folders to make them committable to GitHub
# MAGIC - create the `README.md`, `requirements.txt` and `data_generator.py` files

# COMMAND ----------

dbutils.widgets.text("catalog", "dev", "Catalog")
catalog = dbutils.widgets.get("catalog")
print(f"Environment setup for catalog: {catalog}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Catalog - Schema - Volume

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog}")

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.eduworld")

# COMMAND ----------

spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.eduworld.landing")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Volume Folders

# COMMAND ----------

landing_path = f"/Volumes/{catalog}/eduworld/landing"

folders = [
    "purchases_cdc",
    "purchase_items_cdc",
    "students_cdc",
    "courses",
    "categories",
    "clickstream"
]

for folder in folders:
    dbutils.fs.mkdirs(f"{landing_path}/{folder}")
    print(f"Created: {landing_path}/{folder}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Terminal Commands to Scaffold the Github Folder
# MAGIC
# MAGIC ```
# MAGIC mkdir -p setup
# MAGIC mkdir -p pipelines/ingestion_pipeline/transformations
# MAGIC mkdir -p pipelines/ingestion_pipeline/utilities
# MAGIC mkdir -p pipelines/ingestion_pipeline/tests
# MAGIC mkdir -p pipelines/transformation_pipeline/transformations
# MAGIC mkdir -p pipelines/transformation_pipeline/utilities
# MAGIC mkdir -p pipelines/transformation_pipeline/tests
# MAGIC mkdir -p jobs
# MAGIC mkdir -p bundle/resources
# MAGIC mkdir -p .github/workflows
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## .gitkeep

# COMMAND ----------

# MAGIC %md
# MAGIC Terminal code:
# MAGIC
# MAGIC ```
# MAGIC find setup pipelines jobs bundle .github -type d -empty -exec touch {}/.gitkeep \;
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## README.md, requirements.txt, data_generator.py

# COMMAND ----------

# MAGIC %md
# MAGIC Terminal commands:
# MAGIC
# MAGIC ```
# MAGIC touch README.md
# MAGIC touch requirements.txt
# MAGIC touch data_generator.py
# MAGIC ```