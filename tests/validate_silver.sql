-- Healthy baseline checks. Run in SQL Editor after a successful Silver update.
-- This script is an independent baseline check, NOT a blocking pipeline expectation.
-- Edit the date to match the generated delivery.
WITH bronze AS (
    SELECT count(*) AS rows, count(DISTINCT trade_id) AS unique_ids,
           sum(CAST(CAST(quantity AS DECIMAL(10,0)) * trade_price AS DECIMAL(28,4))) AS total_value
    FROM genie_zeroops.financial_dataops.bronze_trades
    WHERE trade_date = DATE '2026-11-30'
),
silver AS (
    SELECT count(*) AS rows, count(DISTINCT trade_id) AS unique_ids,
           sum(trade_value) AS total_value,
           count_if(symbol IS NULL OR _matched_security_id IS NULL) AS unmatched
    FROM genie_zeroops.financial_dataops.silver_enriched_trades
    WHERE trade_date = DATE '2026-11-30'
)
SELECT b.rows AS bronze_rows, s.rows AS silver_rows,
       s.unique_ids AS silver_unique_ids, s.unmatched,
       b.total_value AS bronze_value, s.total_value AS silver_value,
       CASE WHEN b.rows = 10000 AND b.rows = b.unique_ids
                 AND b.rows = s.rows AND s.rows = s.unique_ids
                 AND s.unmatched = 0 AND b.total_value = s.total_value
            THEN 'PASS' ELSE 'FAIL' END AS baseline_status
FROM bronze b CROSS JOIN silver s;

SELECT trade_id, trade_date, security_id, symbol, sector, trade_side,
       quantity, trade_price, trade_value, currency
FROM genie_zeroops.financial_dataops.silver_enriched_trades
WHERE trade_date = DATE '2026-11-30'
ORDER BY trade_id LIMIT 10;
