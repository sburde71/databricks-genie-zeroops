# Databricks notebook source
# MAGIC %md
# MAGIC # Incident 02 | Duplicate security reference
# MAGIC Simulate a duplicate security ID in the synthetic upstream reference delivery.
# MAGIC Use inject to introduce the issue and restore only after reviewing and approving recovery.
# MAGIC Run only while the financial processing job is idle.

# COMMAND ----------

from datetime import date
from pyspark.sql import functions as F

dbutils.widgets.text("business_date", "2026-11-30", "Business date (YYYY-MM-DD)")
dbutils.widgets.dropdown("action", "inspect", ["inspect", "inject", "restore"], "Incident action")
business_date = date.fromisoformat(dbutils.widgets.get("business_date"))
action = dbutils.widgets.get("action")
root = f"/Volumes/genie_zeroops/financial_dataops/source_data/{business_date.isoformat()}"
security_path = f"{root}/security_master"
backup_path = f"{root}/_incident_02_backup/security_master"
duplicate_id = "SEC001"

# COMMAND ----------

def validate_snapshot(snapshot):
    stats = snapshot.agg(F.count("*").alias("records"),
                         F.countDistinct("security_id").alias("ids")).first()
    if stats.records != 100 or stats.ids != 100:
        raise ValueError("Expected 100 rows and 100 unique securities.")
    if snapshot.filter(F.col("security_id") == duplicate_id).count() != 1:
        raise ValueError("Expected one SEC001 row.")


# Backup the healthy reference snapshot before simulating the duplicate.
if action == "inject":
    original = spark.read.parquet(security_path)
    validate_snapshot(original)
    original.write.mode("overwrite").parquet(backup_path)
    backup = spark.read.parquet(backup_path)
    validate_snapshot(backup)
    duplicate = backup.filter(F.col("security_id") == duplicate_id)
    backup.unionByName(duplicate).coalesce(1).write.mode("overwrite").parquet(security_path)
    print(f"Injected duplicate security ID: {duplicate_id}")
elif action == "restore":
    backup = spark.read.parquet(backup_path)
    validate_snapshot(backup)
    expected = backup.unionByName(backup.filter(F.col("security_id") == duplicate_id))
    active = spark.read.parquet(security_path).select(*expected.columns)
    if active.exceptAll(expected).limit(1).count() or expected.exceptAll(active).limit(1).count():
        raise ValueError("Active snapshot differs from the simulated incident. Review before restoring.")
    backup.coalesce(1).write.mode("overwrite").parquet(security_path)
    print("Original security master restored.")
elif action != "inspect":
    raise ValueError(f"Unsupported action: {action}")

# COMMAND ----------

securities = spark.read.parquet(security_path)
print(f"Security master rows: {securities.count()}")
display(securities.groupBy("security_id").count().filter(F.col("security_id") == duplicate_id))
print(f"Action: {action} | Backup: {backup_path}")
