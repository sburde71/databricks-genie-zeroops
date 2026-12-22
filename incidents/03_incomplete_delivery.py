# Databricks notebook source
# MAGIC %md
# MAGIC # Incident 03 | Silent completeness anomaly
# MAGIC Run only on an isolated synthetic delivery with all other writers idle.
# MAGIC Use inspect first. Retain the original backup and the incomplete evidence.

# COMMAND ----------

from datetime import date
from uuid import uuid4
from pyspark.sql import functions as F

dbutils.widgets.text("business_date", "2026-11-30", "Business date (YYYY-MM-DD)")
dbutils.widgets.dropdown("action", "inspect", ["inspect", "inject", "restore"])
business_date = date.fromisoformat(dbutils.widgets.get("business_date"))
action = dbutils.widgets.get("action")
root = f"/Volumes/genie_zeroops/financial_dataops/source_data/{business_date.isoformat()}"
trade_path = f"{root}/equity_trades"
backup_path = f"{root}/_incident_03_backup/equity_trades"


def check_delivery(df, expected):
    if "execution_price" not in df.columns or "trade_price" in df.columns:
        raise ValueError("Expected the post-migration source price contract.")
    stats = df.agg(F.count("*").alias("records"), F.countDistinct("trade_id").alias("ids"),
                   F.count(F.when(F.col("trade_date") == business_date, 1)).alias("dated")).first()
    if (stats.records, stats.ids, stats.dated) != (expected, expected, expected):
        raise ValueError(f"Expected {expected} distinct trades for {business_date}, got {stats}")


def verify_copy(left, right):
    if sorted(left.dtypes) != sorted(right.dtypes):
        raise ValueError("Delivery schema differs from the expected copy.")
    aligned = right.select(*left.columns)
    if left.exceptAll(aligned).limit(1).count() or aligned.exceptAll(left).limit(1).count():
        raise ValueError("Delivery records differ from the expected copy.")


# COMMAND ----------

current = spark.read.parquet(trade_path)
if action == "inject":
    check_delivery(current, 10000)
    # Keep the first backup for this date. Never silently replace a different backup.
    if not any(entry.name.rstrip("/") == "_incident_03_backup" for entry in dbutils.fs.ls(root)):
        current.write.mode("overwrite").parquet(backup_path)
    backup = spark.read.parquet(backup_path)
    verify_copy(current, backup)
    subset = backup.orderBy("trade_id").limit(1500)
    subset.coalesce(4).write.mode("overwrite").parquet(trade_path)
    check_delivery(spark.read.parquet(trade_path), 1500)
    verify_copy(subset, spark.read.parquet(trade_path))
elif action == "restore":
    backup = spark.read.parquet(backup_path)
    check_delivery(backup, 10000)
    check_delivery(current, 1500)
    verify_copy(current, backup.orderBy("trade_id").limit(1500))
    evidence_path = f"{root}/_incident_03_evidence/{uuid4().hex}"
    current.write.mode("overwrite").parquet(evidence_path)
    verify_copy(current, spark.read.parquet(evidence_path))
    print(f"Incomplete delivery preserved at {evidence_path}")
    backup.coalesce(4).write.mode("overwrite").parquet(trade_path)
    verify_copy(backup, spark.read.parquet(trade_path))
elif action != "inspect":
    raise ValueError(f"Unsupported action: {action}")

delivered = spark.read.parquet(trade_path)
print(f"Action={action} | Delivered trades={delivered.count():,} | Backup path={backup_path}")
display(delivered.orderBy("trade_id").limit(5))
