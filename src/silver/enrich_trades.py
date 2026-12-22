"""Silver equity trade enrichment for Lakeflow Spark Declarative Pipelines.

Run as a pipeline source file, not as a regular interactive notebook.
The single published materialized view keeps financial records only after
critical business expectations pass.
"""

from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

CATALOG = spark.conf.get("zeroops.source_catalog", "genie_zeroops")
SCHEMA = spark.conf.get("zeroops.source_schema", "financial_dataops")
BRONZE_TRADES = f"{CATALOG}.{SCHEMA}.bronze_trades"
BRONZE_SECURITIES = f"{CATALOG}.{SCHEMA}.bronze_security_master"

# Critical constraints fail the update rather than dropping financial records.
QUALITY_RULES = {
    "valid_trade_id": "trade_id IS NOT NULL AND length(trim(trade_id)) > 0",
    "unique_trade_id": "_trade_id_count = 1",
    "valid_trade_date": "trade_date IS NOT NULL AND trade_timestamp IS NOT NULL AND CAST(trade_timestamp AS DATE) = trade_date",
    "valid_security_id": "security_id IS NOT NULL AND length(trim(security_id)) > 0",
    "valid_portfolio_id": "portfolio_id IS NOT NULL AND length(trim(portfolio_id)) > 0",
    "valid_trade_side": "trade_side IS NOT NULL AND trade_side IN ('BUY', 'SELL')",
    "valid_quantity": "quantity IS NOT NULL AND quantity BETWEEN 1 AND 9999999999",
    "valid_trade_price": "trade_price IS NOT NULL AND trade_price > 0",
    "valid_currency": "currency IS NOT NULL AND currency = 'USD'",
    "nonempty_security_master": "_reference_row_count > 0",
    "unique_security_ids": "_reference_row_count = _reference_distinct_id_count",
    "valid_security_master": "_reference_invalid_count = 0",
    "matched_active_security": "_matched_security_id IS NOT NULL AND _reference_is_active IS TRUE",
    "matching_security_currency": "_reference_currency IS NOT NULL AND currency = _reference_currency",
    "valid_trade_value": "trade_value IS NOT NULL AND trade_value > 0",
    "valid_ingestion_metadata": "batch_id IS NOT NULL AND ingested_at IS NOT NULL",
}


@dp.materialized_view(
    name="silver_enriched_trades",
    comment="Validated equity trades enriched with current security reference data",
)
@dp.expect_all_or_fail(QUALITY_RULES)
def silver_enriched_trades():
    """Return a declarative batch query; Lakeflow manages execution and writes."""
    trades = spark.read.table(BRONZE_TRADES)
    securities = spark.read.table(BRONZE_SECURITIES)

    # Count each trade key before the join, independently of reference cardinality.
    trade_window = Window.partitionBy("trade_id")
    trades = trades.withColumn(
        "_trade_id_count", F.count(F.lit(1)).over(trade_window)
    )

    # Audit the entire current reference snapshot, even securities not traded
    # in the current input. A duplicate cannot pass merely because it is unused.
    invalid_reference = (
        F.col("security_id").isNull()
        | (F.length(F.trim("security_id")) == 0)
        | F.col("symbol").isNull()
        | (F.length(F.trim("symbol")) == 0)
        | F.col("security_name").isNull()
        | (F.length(F.trim("security_name")) == 0)
        | F.col("exchange").isNull()
        | (F.length(F.trim("exchange")) == 0)
        | F.col("sector").isNull()
        | (F.length(F.trim("sector")) == 0)
        | F.col("country").isNull()
        | (F.col("country") != "US")
        | F.col("currency").isNull()
        | (F.col("currency") != "USD")
        | F.col("is_active").isNull()
    )
    reference_audit = securities.agg(
        F.count("*").alias("_reference_row_count"),
        F.countDistinct("security_id").alias("_reference_distinct_id_count"),
        F.coalesce(
            F.sum(F.when(invalid_reference, 1).otherwise(0)), F.lit(0)
        ).alias("_reference_invalid_count"),
    )

    # Left join preserves unmatched trades so the expectation can reject them.
    # No deduplication or filtering hides invalid upstream business records.
    enriched = trades.alias("t").join(
        securities.alias("s"),
        F.col("t.security_id") == F.col("s.security_id"),
        "left",
    ).select(
        "t.*",
        F.col("s.symbol").alias("symbol"),
        F.col("s.security_name").alias("security_name"),
        F.col("s.exchange").alias("exchange"),
        F.col("s.sector").alias("sector"),
        F.col("s.country").alias("country"),
        F.col("s.security_id").alias("_matched_security_id"),
        F.col("s.currency").alias("_reference_currency"),
        F.col("s.is_active").alias("_reference_is_active"),
    )

    # Bound quantity precision before multiplication to preserve four decimals.
    # TRY_CAST makes invalid amounts observable to the fail-on-violation rules.
    return enriched.crossJoin(reference_audit).withColumn(
        "trade_value",
        F.expr(
            "try_cast(try_cast(quantity AS DECIMAL(10,0)) * trade_price "
            "AS DECIMAL(28,4))"
        ),
    )
