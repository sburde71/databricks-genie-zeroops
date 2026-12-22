-- Independent healthy-baseline check. Run after a successful Gold notebook run.
-- The 10,000-row target is a baseline check, not a production blocking rule.
-- Edit the date if the source delivery uses a different business date.
WITH silver AS (
    SELECT currency,
           count(*) AS trade_count,
           sum(CASE WHEN trade_side = 'BUY' THEN quantity ELSE 0 END) AS buy_quantity,
           sum(CASE WHEN trade_side = 'SELL' THEN quantity ELSE 0 END) AS sell_quantity,
           sum(CASE WHEN trade_side = 'BUY' THEN trade_value ELSE CAST(0 AS DECIMAL(28,4)) END) AS buy_value,
           sum(CASE WHEN trade_side = 'SELL' THEN trade_value ELSE CAST(0 AS DECIMAL(28,4)) END) AS sell_value,
           sum(trade_value) AS gross_value,
           sum(CASE WHEN trade_side = 'BUY' THEN trade_value ELSE -trade_value END) AS net_value
    FROM genie_zeroops.financial_dataops.silver_enriched_trades
    WHERE trade_date = DATE '2026-11-30'
    GROUP BY currency
), gold AS (
    SELECT currency, count(*) AS gold_groups,
           count(DISTINCT struct(trade_date, portfolio_id, security_id, currency)) AS unique_groups,
           sum(trade_count) AS trade_count, sum(buy_quantity) AS buy_quantity,
           sum(sell_quantity) AS sell_quantity,
           sum(buy_value) AS buy_value, sum(sell_value) AS sell_value,
           sum(gross_traded_value) AS gross_value, sum(net_traded_value) AS net_value
    FROM genie_zeroops.financial_dataops.gold_trade_exposure
    WHERE trade_date = DATE '2026-11-30'
    GROUP BY currency
), results AS (
    SELECT coalesce(s.currency, g.currency) AS currency,
           s.trade_count AS silver_trades, g.trade_count AS gold_trades,
           g.gold_groups, g.unique_groups,
           s.gross_value AS silver_gross_value, g.gross_value AS gold_gross_value,
           s.net_value AS silver_net_value, g.net_value AS gold_net_value,
           CASE WHEN s.currency = 'USD' AND g.currency = 'USD'
                     AND s.trade_count = 10000 AND g.trade_count = s.trade_count
                     AND g.gold_groups = g.unique_groups
                     AND s.buy_quantity = g.buy_quantity AND s.sell_quantity = g.sell_quantity
                     AND s.buy_value = g.buy_value AND s.sell_value = g.sell_value
                     AND s.gross_value = g.gross_value AND s.net_value = g.net_value
                THEN 'PASS' ELSE 'FAIL' END AS baseline_status
    FROM silver s FULL OUTER JOIN gold g ON s.currency = g.currency
)
SELECT * FROM results
UNION ALL
SELECT 'NO_DATA', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 'FAIL'
WHERE NOT EXISTS (SELECT 1 FROM results);

-- Preview portfolio/security metrics.
SELECT * FROM genie_zeroops.financial_dataops.gold_trade_exposure
WHERE trade_date = DATE '2026-11-30'
ORDER BY portfolio_id, security_id, currency
LIMIT 10;
