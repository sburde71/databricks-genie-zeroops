# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 02 | Bronze ingestion
# MAGIC Read a delivered batch from the Unity Catalog volume, enforce its structural contract, add audit metadata, and publish managed Delta tables.
# MAGIC Business-quality checks belong to Silver; Bronze preserves source records, including duplicates.

# COMMAND ----------

from datetime import date
from pyspark.sql import functions as F

dbutils.widgets.text("business_date", "2026-11-30", "Business date (YYYY-MM-DD)")
# Recreate the old contract only when explicitly replaying Incident 01.
dbutils.widgets.dropdown("price_contract", "execution_price", ["execution_price", "trade_price"])
price_contract = dbutils.widgets.get("price_contract")
if price_contract not in ("execution_price", "trade_price"):
    raise ValueError("Unsupported price contract")
business_date = date.fromisoformat(dbutils.widgets.get("business_date"))
date_key = business_date.isoformat()

CATALOG = "genie_zeroops"
SCHEMA = "financial_dataops"
namespace = f"{CATALOG}.{SCHEMA}"
source_root = f"/Volumes/{CATALOG}/{SCHEMA}/source_data/{date_key}"
trade_table = f"{namespace}.bronze_trades"
security_table = f"{namespace}.bronze_security_master"
trade_batch_id = f"TRADES-{date_key}"
security_batch_id = f"SECURITY-{date_key}"
spark.conf.set("spark.sql.session.timeZone", "UTC")

def log(event, **fields):
    print({"stage": "bronze", "business_date": date_key, "event": event, **fields})

log("START", source=source_root)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read and validate source contracts
# MAGIC Validate types, required column names and the delivery date before writing anything. Do not silently cast incompatible types or discard source records.

# COMMAND ----------

# Upstream renamed trade_price to execution_price in the equity_trades delivery
# (confirmed intentional, effective 2026-11-30). Validate the source under its new
# column name, then normalize back to the published Bronze schema so Silver, Gold
# and existing table contracts remain unchanged.
trade_contract = {
    "trade_id": "string",
    "trade_date": "date",
    "trade_timestamp": "timestamp",
    "security_id": "string",
    "portfolio_id": "string",
    "trade_side": "string",
    "quantity": "bigint",
    "trade_price": "decimal(18,4)",
    "currency": "string",
}
# Require exactly one specific price field, including the declared decimal type.
source_trade_contract = {
    price_contract if name == "trade_price" else name: dtype
    for name, dtype in trade_contract.items()
}
security_contract = {
    "security_id": "string",
    "symbol": "string",
    "security_name": "string",
    "exchange": "string",
    "sector": "string",
    "country": "string",
    "currency": "string",
    "is_active": "boolean",
}

def check_contract(df, contract, label):
    actual = {field.name: field.dataType.simpleString() for field in df.schema.fields}
    if actual != contract:
        raise ValueError(f"{label} schema mismatch: expected={contract}; actual={actual}")
    return df.select(*contract)

raw_trades = spark.read.parquet(f"{source_root}/equity_trades")
raw_securities = spark.read.parquet(f"{source_root}/security_master")
trades = check_contract(raw_trades, source_trade_contract, "equity_trades")
if price_contract != "trade_price":
    trades = trades.withColumnRenamed(price_contract, "trade_price")
securities = check_contract(raw_securities, security_contract, "security_master")

trade_count = trades.count()
security_count = securities.count()
if trade_count == 0 or security_count == 0:
    raise ValueError("Empty source delivery; refusing to overwrite existing data")
if trades.filter(F.col("trade_date").isNull() | (F.col("trade_date") != F.lit(business_date))).limit(1).count():
    raise ValueError(f"Source trade_date must match delivery date {date_key}")

log("SOURCE_VALIDATED", trades=trade_count, securities=security_count)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Add audit metadata and create target tables
# MAGIC The batch ID is stable for a logical delivery; the ingestion timestamp describes this execution. Managed Delta tables have explicit schemas.

# COMMAND ----------

def add_audit(df, batch_id):
    return df.withColumn("batch_id", F.lit(batch_id)).withColumn("ingested_at", F.current_timestamp())

bronze_trades = add_audit(trades, trade_batch_id)
bronze_securities = add_audit(securities, security_batch_id)
audit_contract = {"batch_id": "string", "ingested_at": "timestamp"}

def ensure_delta_table(table_name, business_contract):
    contract = {**business_contract, **audit_contract}
    columns = ", ".join(f"`{name}` {dtype}" for name, dtype in contract.items())
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table_name} ({columns}) USING DELTA")
    check_contract(spark.table(table_name), contract, table_name)

ensure_delta_table(trade_table, trade_contract)
ensure_delta_table(security_table, security_contract)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Publish Bronze Delta tables
# MAGIC Selective overwrite replaces only the selected trade date, preserving other dates. Security master is a current full snapshot. Each Delta write is atomic, but the pair is not a single transaction; serialize runs and rerun the same date after a partial failure.

# COMMAND ----------

(bronze_trades.write.format("delta").mode("overwrite")
 .option("replaceWhere", f"trade_date = DATE '{date_key}'")
 .saveAsTable(trade_table))
log("TRADES_COMMITTED", table=trade_table, rows=trade_count)

(bronze_securities.write.format("delta").mode("overwrite")
 .saveAsTable(security_table))
log("SECURITIES_COMMITTED", table=security_table, rows=security_count)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reconcile persisted data
# MAGIC Check counts, audit fields and exact business-record equivalence (including duplicate multiplicity). Key uniqueness is reported, not enforced here, so invalid business records remain available for downstream quality checks.

# COMMAND ----------

stored_trades = spark.table(trade_table).filter(F.col("trade_date") == F.lit(business_date))
stored_securities = spark.table(security_table)

def reconcile(source, target, contract, batch_id, expected_count, key):
    actual_count = target.count()
    if actual_count != expected_count:
        raise RuntimeError(f"Row count mismatch: expected={expected_count}; actual={actual_count}")
    if target.filter(F.col("batch_id").isNull() | (F.col("batch_id") != batch_id)
                     | F.col("ingested_at").isNull()).limit(1).count():
        raise RuntimeError(f"Invalid audit metadata for {batch_id}")
    actual = target.select(*contract)
    expected = source.select(*contract)
    if expected.exceptAll(actual).limit(1).count() or actual.exceptAll(expected).limit(1).count():
        raise RuntimeError(f"Source-to-Bronze record mismatch for {batch_id}")
    distinct_keys = actual.select(key).distinct().count()
    log("RECONCILED", batch_id=batch_id, rows=actual_count, distinct_keys=distinct_keys)
    return actual_count

written_trades = reconcile(trades, stored_trades, trade_contract, trade_batch_id, trade_count, "trade_id")
written_securities = reconcile(securities, stored_securities, security_contract, security_batch_id, security_count, "security_id")
log("PASS", trades=written_trades, securities=written_securities)

# COMMAND ----------

display(stored_trades.orderBy("trade_id").limit(10))
display(stored_securities.orderBy("security_id").limit(10))
