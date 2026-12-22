# Databricks notebook source
# MAGIC %md
# MAGIC # Incident 01 | Upstream schema drift
# MAGIC Rename an upstream price column in the synthetic Parquet delivery. Run only when the processing job is idle.

# COMMAND ----------

from datetime import date
from uuid import uuid4

dbutils.widgets.text("business_date", "2026-11-30", "Business date (YYYY-MM-DD)")
business_date = date.fromisoformat(dbutils.widgets.get("business_date"))
root = f"/Volumes/genie_zeroops/financial_dataops/source_data/{business_date.isoformat()}"
trade_path = f"{root}/equity_trades"
backup_path = f"{root}/_incident_01_backups/{uuid4().hex}"

original = spark.read.parquet(trade_path)
if "trade_price" not in original.columns or "execution_price" in original.columns:
    raise ValueError("Expected original price column; check whether incident was already injected.")
print("Original source schema:")
original.printSchema()

# COMMAND ----------

# Preserve the original delivery and read from a different path before overwriting.
original.write.mode("overwrite").parquet(backup_path)
print(f"Original delivery backup: {backup_path}")

(spark.read.parquet(backup_path)
 .withColumnRenamed("trade_price", "execution_price")
 .coalesce(4).write.mode("overwrite").parquet(trade_path))

# COMMAND ----------

changed = spark.read.parquet(trade_path)
print("Updated source schema:")
changed.printSchema()
print(f"Source records: {changed.count():,}")
print("Run the existing financial_trade_processing_job to observe the impact.")
