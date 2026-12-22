# Databricks notebook source
# MAGIC %md
# MAGIC # Prepare a healthy synthetic delivery for one date
# MAGIC Run interactively from the Databricks Git folder. Choose a fresh day and
# MAGIC review the date before setting confirm_write to yes. Runs the generator
# MAGIC and Bronze sequentially. The security master is a current snapshot.

# COMMAND ----------

from datetime import date

dbutils.widgets.text("business_date", "")
dbutils.widgets.dropdown("confirm_write", "no", ["no", "yes"])
day = date.fromisoformat(dbutils.widgets.get("business_date")).isoformat()
if dbutils.widgets.get("confirm_write") != "yes":
    raise ValueError("Review the synthetic delivery date and set confirm_write=yes.")

# Run only after the initial healthy baseline has created the tables and volume.
namespace = "genie_zeroops.financial_dataops"
volume = "/Volumes/genie_zeroops/financial_dataops/source_data"
if any(item.name.rstrip("/") == day for item in dbutils.fs.ls(volume)):
    raise ValueError(f"Source date {day} already exists. Inspect it before proceeding.")
if spark.sql(f"SELECT 1 FROM {namespace}.bronze_trades WHERE trade_date = DATE '{day}' LIMIT 1").count():
    raise ValueError(f"Bronze already contains {day}.")
security = spark.sql(f"SELECT COUNT(*) AS n, COUNT(DISTINCT security_id) AS ids "
                     f"FROM {namespace}.bronze_security_master").first()
if security.n != 100 or security.ids != 100:
    raise ValueError("Restore the healthy security snapshot before preparing another day.")

# COMMAND ----------

dbutils.notebook.run("./generate_sample_data", 900, {
    "business_date": day, "trade_count": "10000", "seed": "42",
    "price_column": "execution_price"
})
dbutils.notebook.run("../src/bronze/ingest_financial_data", 900, {
    "business_date": day, "price_contract": "execution_price"
})
print(f"Prepared {day} through Bronze. Run the processing job on the target date afterwards.")
