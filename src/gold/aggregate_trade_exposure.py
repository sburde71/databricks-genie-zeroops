# Databricks notebook source
# MAGIC %md
# MAGIC # 03 | Gold financial trade exposure
# MAGIC Aggregate validated Silver transactions by business date, portfolio, security and currency.
# MAGIC Publish traded quantities and values, not positions or mark-to-market exposure.

# COMMAND ----------

from datetime import date
from decimal import Decimal
from pyspark.sql import functions as F

dbutils.widgets.text("business_date", "2026-11-30", "Business date (YYYY-MM-DD)")
business_date = date.fromisoformat(dbutils.widgets.get("business_date"))
date_key = business_date.isoformat()

namespace = "genie_zeroops.financial_dataops"
bronze_table = f"{namespace}.bronze_trades"
silver_table = f"{namespace}.silver_enriched_trades"
gold_table = f"{namespace}.gold_trade_exposure"
keys = ["trade_date", "portfolio_id", "security_id", "currency"]
money_type = "decimal(38,4)"
spark.conf.set("spark.sql.session.timeZone", "UTC")

def log(event, **fields):
    print({"stage": "gold", "business_date": date_key, "event": event, **fields})

log("START", source=silver_table, target=gold_table)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read and verify the selected Silver batch
# MAGIC Compare the current Silver trade records with Bronze, including batch audit metadata.
# MAGIC This guards against consuming stale Silver results after an upstream change. The job must still require a successful Silver update.

# COMMAND ----------

trade_columns = [
    "trade_id", "trade_date", "trade_timestamp", "security_id", "portfolio_id",
    "trade_side", "quantity", "trade_price", "currency", "batch_id", "ingested_at",
]
silver = (spark.read.table(silver_table)
          .filter(F.col("trade_date") == F.lit(business_date))
          .select(*trade_columns, "trade_value"))
bronze = (spark.read.table(bronze_table)
          .filter(F.col("trade_date") == F.lit(business_date))
          .select(*trade_columns))

silver_count = silver.count()
if silver_count == 0:
    raise RuntimeError(f"No Silver records for {date_key}; refusing to replace existing Gold data")

def assert_same_records(left, right, columns, label):
    lhs, rhs = left.select(*columns), right.select(*columns)
    if lhs.exceptAll(rhs).limit(1).count() or rhs.exceptAll(lhs).limit(1).count():
        raise RuntimeError(f"{label}: record reconciliation failed")

assert_same_records(bronze, silver, trade_columns, "Bronze-to-Silver")

if silver.filter(
    F.col("trade_id").isNull() | F.col("portfolio_id").isNull()
    | F.col("security_id").isNull() | F.col("currency").isNull()
    | (F.col("currency") != "USD") | F.col("trade_side").isNull()
    | (~F.col("trade_side").isin("BUY", "SELL"))
    | F.col("quantity").isNull() | (F.col("quantity") <= 0)
    | F.col("trade_value").isNull() | (F.col("trade_value") <= 0)
).limit(1).count():
    raise RuntimeError("Invalid Silver business records")

if silver.select("trade_id").distinct().count() != silver_count:
    raise RuntimeError("Duplicate Silver trade IDs")

log("SOURCE_VALIDATED", trades=silver_count)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Aggregate business-ready metrics
# MAGIC Buy and sell quantities and values are positive. Gross traded value is total turnover;
# MAGIC net traded value is signed buy minus sell. Aggregate signed trade values directly to
# MAGIC preserve monetary scale rather than subtracting maximum-precision aggregate decimals.

# COMMAND ----------

buy = F.col("trade_side") == "BUY"
sell = F.col("trade_side") == "SELL"
qty = F.col("quantity")
value = F.col("trade_value")
zero = F.lit(Decimal("0.0000")).cast("decimal(28,4)")

gold = silver.groupBy(*keys).agg(
    F.count("*").cast("long").alias("trade_count"),
    F.sum(F.when(buy, qty).otherwise(F.lit(0))).cast("long").alias("buy_quantity"),
    F.sum(F.when(sell, qty).otherwise(F.lit(0))).cast("long").alias("sell_quantity"),
    F.sum(F.when(buy, value).otherwise(zero)).cast(money_type).alias("buy_value"),
    F.sum(F.when(sell, value).otherwise(zero)).cast(money_type).alias("sell_value"),
    F.sum(value).cast(money_type).alias("gross_traded_value"),
    F.sum(F.when(buy, value).otherwise(-value)).cast(money_type).alias("net_traded_value"),
)

metrics = [
    "trade_count", "buy_quantity", "sell_quantity", "buy_value", "sell_value",
    "gross_traded_value", "net_traded_value",
]
invalid = F.lit(False)
for name in metrics:
    invalid = invalid | F.col(name).isNull()
if gold.filter(invalid).limit(1).count():
    raise RuntimeError("Null aggregate metric; check numeric overflow")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Publish the Gold Delta table
# MAGIC Replace only the selected business date. Other business dates remain untouched.
# MAGIC Serialize writes and keep the source tables stable during the run.

# COMMAND ----------

contract = {
    "trade_date": "date",
    "portfolio_id": "string",
    "security_id": "string",
    "currency": "string",
    "trade_count": "bigint",
    "buy_quantity": "bigint",
    "sell_quantity": "bigint",
    "buy_value": money_type,
    "sell_value": money_type,
    "gross_traded_value": money_type,
    "net_traded_value": money_type,
}
columns = ", ".join(f"`{name}` {dtype}" for name, dtype in contract.items())
spark.sql(f"CREATE TABLE IF NOT EXISTS {gold_table} ({columns}) USING DELTA")
actual = {field.name: field.dataType.simpleString() for field in spark.table(gold_table).schema.fields}
if actual != contract:
    raise RuntimeError(f"Gold target schema mismatch: expected={contract}; actual={actual}")

(gold.select(*contract).write.format("delta").mode("overwrite")
 .option("replaceWhere", f"trade_date = DATE '{date_key}'")
 .saveAsTable(gold_table))
log("GOLD_COMMITTED", table=gold_table)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reconcile persisted Gold metrics
# MAGIC Verify exact grouped records, key uniqueness and financial totals by currency.
# MAGIC Reconciliation uses the actual source count rather than a fixed expected batch size.

# COMMAND ----------

stored = spark.read.table(gold_table).filter(F.col("trade_date") == F.lit(business_date))
assert_same_records(gold, stored, list(contract), "Calculated-to-persisted Gold")
group_count = stored.count()
if stored.select(*keys).distinct().count() != group_count:
    raise RuntimeError("Duplicate Gold aggregation keys")

# Independently calculate totals from Silver, then compare with persisted Gold.
source_totals = silver.groupBy("currency").agg(
    F.count("*").alias("trade_count"),
    F.sum(F.when(buy, qty).otherwise(F.lit(0))).alias("buy_quantity"),
    F.sum(F.when(sell, qty).otherwise(F.lit(0))).alias("sell_quantity"),
    F.sum(F.when(buy, value).otherwise(zero)).cast(money_type).alias("buy_value"),
    F.sum(F.when(sell, value).otherwise(zero)).cast(money_type).alias("sell_value"),
    F.sum(value).cast(money_type).alias("gross_traded_value"),
    F.sum(F.when(sell, -value).otherwise(value)).cast(money_type).alias("net_traded_value"),
)
target_totals = stored.groupBy("currency").agg(
    *[F.sum(name).cast(contract[name]).alias(name) for name in metrics]
)
for totals in (source_totals, target_totals):
    if totals.filter(invalid).limit(1).count():
        raise RuntimeError("Null reconciliation metric; check numeric overflow")

assert_same_records(source_totals, target_totals, ["currency", *metrics], "Silver-to-Gold totals")
log("PASS", silver_trades=silver_count, gold_groups=group_count)

# COMMAND ----------

display(stored.orderBy(*keys).limit(10))
display(target_totals)
