# Databricks notebook source
# MAGIC %md
# MAGIC # Independent trade completeness check
# MAGIC Run after the processing job for the same business date. No writes or repairs.

# COMMAND ----------

from datetime import date
from decimal import Decimal, InvalidOperation
from math import ceil
from statistics import median


def validate_trade_completeness(session, business_date, lookback_days=7, minimum_ratio="0.80"):
    """Compare the requested date with the latest N earlier dates present in Bronze."""
    day = date.fromisoformat(business_date).isoformat()
    try:
        days = int(str(lookback_days))
        ratio = Decimal(str(minimum_ratio))
    except (ValueError, InvalidOperation) as exc:
        raise ValueError("Invalid monitoring parameters") from exc
    if not 1 <= days <= 365 or not ratio.is_finite() or not 0 < ratio <= 1:
        raise ValueError("Use 1 to 365 prior dates and a minimum ratio in (0, 1].")

    # One snapshot for both historical and current counts. Missing target means zero.
    rows = session.sql(f"""
        WITH daily AS (
            SELECT trade_date, COUNT(*) AS trade_count
            FROM genie_zeroops.financial_dataops.bronze_trades
            WHERE trade_date <= DATE '{day}'
            GROUP BY trade_date
        ), history AS (
            SELECT trade_count FROM daily
            WHERE trade_date < DATE '{day}'
            ORDER BY trade_date DESC LIMIT {days}
        )
        SELECT 'history' AS period_kind, trade_count FROM history
        UNION ALL
        SELECT 'target' AS period_kind, trade_count FROM daily
        WHERE trade_date = DATE '{day}'
    """).collect()
    history = [row['trade_count'] for row in rows if row['period_kind'] == 'history']
    if len(history) != days:
        raise ValueError(f"Insufficient historical trading data before {day}. "
                         f"Expected {days} distinct dates, found {len(history)}.")
    actual = sum(row['trade_count'] for row in rows if row['period_kind'] == 'target')
    baseline = median(Decimal(count) for count in history)
    minimum = ceil(baseline * ratio)
    details = (f"Business Date={day} | Historical Median={baseline:,} | "
               f"Minimum Acceptable Volume={minimum:,} | Actual Records={actual:,}")
    if actual < minimum:
        raise ValueError(f"Trade completeness validation failed | {details}")
    print(f"Trade completeness validation passed | {details}")
    return actual, minimum


# COMMAND ----------

if __name__ == "__main__":
    dbutils.widgets.text("business_date", "2026-11-30")
    dbutils.widgets.text("lookback_days", "7")
    dbutils.widgets.text("minimum_ratio", "0.80")
    validate_trade_completeness(
        spark, dbutils.widgets.get("business_date"),
        dbutils.widgets.get("lookback_days"), dbutils.widgets.get("minimum_ratio")
    )
