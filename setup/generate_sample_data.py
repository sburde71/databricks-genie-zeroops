# Databricks notebook source
# MAGIC %md
# MAGIC # 01 | Synthetic financial source delivery
# MAGIC Generate a repeatable equity-trade batch and a security reference snapshot, land both as Parquet files in a governed Unity Catalog volume, and validate the published source delivery.
# MAGIC
# MAGIC All data is synthetic. No external API or real financial records are used. Bronze ingestion is intentionally separate.

# COMMAND ----------

from datetime import date, datetime, time, timezone
from decimal import Decimal

from pyspark.sql import functions as F

dbutils.widgets.text("business_date", "2026-11-30", "Business date (YYYY-MM-DD)")
dbutils.widgets.text("trade_count", "10000", "Trade count")
dbutils.widgets.text("seed", "42", "Seed")

# Use trade_price only for the pre-migration replay in Incident 01.
dbutils.widgets.dropdown("price_column", "execution_price", ["execution_price", "trade_price"])
price_column = dbutils.widgets.get("price_column")
if price_column not in ("execution_price", "trade_price"):
    raise ValueError("Unsupported source price column")

business_date = date.fromisoformat(dbutils.widgets.get("business_date"))
trade_count = int(dbutils.widgets.get("trade_count"))
seed = int(dbutils.widgets.get("seed"))

if not 1 <= trade_count <= 1_000_000:
    raise ValueError("trade_count must be between 1 and 1,000,000")
if not 0 <= seed <= 2_147_483_647:
    raise ValueError("seed must be a nonnegative 32-bit integer")

CATALOG = "genie_zeroops"
SCHEMA = "financial_dataops"
VOLUME = "source_data"
SECURITY_COUNT = 100
PORTFOLIO_COUNT = 20
date_key = business_date.isoformat()
start_epoch = int(datetime.combine(business_date, time.min, tzinfo=timezone.utc).timestamp())

# Scope writes to the isolated synthetic delivery for one business date.
root = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/{date_key}"
trade_path = f"{root}/equity_trades"
security_path = f"{root}/security_master"

spark.conf.set("spark.sql.session.timeZone", "UTC")
print(f"Source delivery: {date_key}; trades={trade_count}; securities={SECURITY_COUNT}; seed={seed}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate security reference data
# MAGIC Stable synthetic identifiers, sector and exchange assignments for one reference snapshot.

# COMMAND ----------

def bucket(key, salt: str, size: int, date_salt: str = ""):
    """Stable, nonnegative hash bucket for reproducible synthetic attributes."""
    return F.pmod(F.xxhash64(key, F.lit(seed), F.lit(salt), F.lit(date_salt)), F.lit(size))

def padded_id(prefix: str, number, width: int):
    return F.concat(F.lit(prefix), F.lpad(number.cast("string"), width, "0"))

def choose(values, index):
    return F.element_at(F.array(*[F.lit(value) for value in values]), (index + 1).cast("int"))

security_ids = spark.range(1, SECURITY_COUNT + 1)
securities = security_ids.select(
    padded_id("SEC", F.col("id"), 3).alias("security_id"),
    padded_id("SYN", F.col("id"), 3).alias("symbol"),
    F.concat(F.lit("Synthetic Security "), F.col("id").cast("string")).alias("security_name"),
    choose(["XNYS", "XNAS"], bucket(F.col("id"), "exchange", 2)).alias("exchange"),
    choose(
        ["Technology", "Financials", "Healthcare", "Industrials", "Energy",
         "Consumer Staples", "Consumer Discretionary", "Utilities"],
        bucket(F.col("id"), "sector", 8),
    ).alias("sector"),
    F.lit("US").alias("country"),
    F.lit("USD").alias("currency"),
    F.lit(True).alias("is_active"),
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate equity trades
# MAGIC Trade IDs are unique across dates. Quantities are positive integers, prices use exact decimal arithmetic, and security IDs reference the synthetic master. Independent salted hashes avoid a dependency on partition order.

# COMMAND ----------

trade_ids = spark.range(1, trade_count + 1)
i = F.col("id")
# A synthetic 6.5-hour trading window, beginning at 14:30 UTC.
seconds = F.lit(start_epoch + 14 * 3600 + 30 * 60) + bucket(i, "timestamp", 23_400, date_key)
# Integer price ticks, multiplied by a decimal literal (no floating-point money).
price_ticks = F.lit(50_000) + bucket(i, "price", 9_950_001, date_key)
trades = trade_ids.select(
    F.concat(F.lit(f"TRD-{business_date:%Y%m%d}-"), F.lpad(i.cast("string"), 7, "0")).alias("trade_id"),
    F.lit(business_date).cast("date").alias("trade_date"),
    F.timestamp_seconds(seconds).alias("trade_timestamp"),
    padded_id("SEC", bucket(i, "security", SECURITY_COUNT, date_key) + 1, 3).alias("security_id"),
    padded_id("PF", bucket(i, "portfolio", PORTFOLIO_COUNT, date_key) + 1, 3).alias("portfolio_id"),
    choose(["BUY", "SELL"], bucket(i, "side", 2, date_key)).alias("trade_side"),
    (bucket(i, "quantity", 5_000, date_key) + 1).cast("long").alias("quantity"),
    (price_ticks * F.lit(Decimal("0.0001"))).cast("decimal(18,4)").alias(price_column),
    F.lit("USD").alias("currency"),
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Publish source files
# MAGIC A managed volume represents the upstream file-delivery boundary. Only the selected date's two synthetic folders are replaced on replay. Do not run concurrent writers for the same date. Parquet directory replacement is not a cross-dataset atomic transaction.

# COMMAND ----------

spark.sql(
    f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.{VOLUME} "
    "COMMENT 'Synthetic source deliveries for Genie ZeroOps Autopilot'"
)

# Use a small number of files for the demo; avoid a single-file bottleneck at scale.
securities.coalesce(1).write.mode("overwrite").parquet(security_path)
trades.coalesce(4).write.mode("overwrite").parquet(trade_path)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validate published files
# MAGIC Read the actual files back, check row counts, key uniqueness, required attributes, price precision and reference integrity. Only then consider the delivery ready for Bronze ingestion.

# COMMAND ----------

landed_trades = spark.read.parquet(trade_path)
landed_securities = spark.read.parquet(security_path)

trade_stats = landed_trades.agg(
    F.count("*").alias("rows"),
    F.countDistinct("trade_id").alias("unique_ids"),
    F.sum(F.when(
        F.col("trade_id").isNull() | F.col("trade_date").isNull()
        | (F.col("trade_date") != F.lit(business_date))
        | F.col("trade_timestamp").isNull()
        | (F.to_date("trade_timestamp") != F.lit(business_date))
        | F.col("security_id").isNull() | F.col("portfolio_id").isNull()
        | F.col("trade_side").isNull() | (~F.col("trade_side").isin("BUY", "SELL"))
        | F.col("quantity").isNull() | (F.col("quantity") <= 0)
        | F.col(price_column).isNull() | (F.col(price_column) <= 0)
        | F.col("currency").isNull() | (F.col("currency") != "USD"),
        1,
    ).otherwise(0)).alias("invalid_rows"),
).first()

security_stats = landed_securities.agg(
    F.count("*").alias("rows"),
    F.countDistinct("security_id").alias("unique_ids"),
    F.sum(F.when(
        F.col("security_id").isNull() | F.col("symbol").isNull()
        | F.col("security_name").isNull() | F.col("exchange").isNull()
        | F.col("sector").isNull() | F.col("country").isNull()
        | (F.col("country") != "US") | F.col("currency").isNull()
        | (F.col("currency") != "USD") | F.col("is_active").isNull()
        | (~F.col("is_active")),
        1,
    ).otherwise(0)).alias("invalid_rows"),
).first()

unmatched = landed_trades.join(
    landed_securities.select("security_id", "currency"), ["security_id", "currency"], "left_anti"
).count()

if (
    trade_stats.rows != trade_count or trade_stats.unique_ids != trade_count
    or trade_stats.invalid_rows != 0 or security_stats.rows != SECURITY_COUNT
    or security_stats.unique_ids != SECURITY_COUNT or security_stats.invalid_rows != 0
    or unmatched != 0
    or landed_trades.schema[price_column].dataType.simpleString() != "decimal(18,4)"
):
    raise RuntimeError(
        f"Source delivery failed validation: trades={trade_stats}, "
        f"securities={security_stats}, unmatched={unmatched}"
    )

print(f"PASS | trades={trade_stats.rows:,} | securities={security_stats.rows:,} | unmatched={unmatched}")
print(f"Equity trades: {trade_path}")
print(f"Security master: {security_path}")

# COMMAND ----------

display(landed_trades.orderBy("trade_id").limit(10))
display(landed_securities.orderBy("security_id").limit(10))
