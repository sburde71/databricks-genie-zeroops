# Gold financial trade exposure

Prerequisites: successful Bronze ingestion and Silver pipeline refresh for the selected date, Silver reconciliation PASS, and permission to read inputs/create and write managed Delta tables.

Open src/gold/aggregate_trade_exposure.py in the Databricks Git folder, attach serverless compute, set business_date (default 2026-11-30) and Run all. The notebook checks Bronze-to-Silver record equivalence for the selected trade date, including audit metadata. This is a partial stale-data guard, not a substitute for successful Silver pipeline orchestration or checking the reference snapshot refresh.

Gold grain: trade_date, portfolio_id, security_id, currency. Metrics: trade_count, buy_quantity, sell_quantity, buy_value, sell_value, gross_traded_value and net_traded_value. These are trade-flow metrics, not positions, holdings, or marked-to-market exposure. Currency is retained in the aggregation key. Exact monetary values use DECIMAL(38,4) storage; totals are accumulated directly from trade-level values, avoiding scale loss from adding or subtracting maximum-precision aggregate decimals.

The target is a managed Delta table. Date-scoped replaceWhere makes replays safe for the selected business date. Runs must be serialized and inputs held stable. The post-write reconciliation compares exact grouped results and currency-level totals. A failed post-write validation blocks downstream job success but does not roll back an already committed Delta write. No hard-coded volume rule in the notebook, so an otherwise valid incomplete batch can succeed for the later monitoring scenario.

Run tests/validate_gold.sql separately in SQL Editor after a successful run. Expect 10,000 underlying trades, equal Silver and Gold totals, unique Gold group keys and PASS. The actual number of Gold rows is the number of observed group combinations, not a fixed number. Rerun the same batch to verify replay behavior. Inspect lineage in Catalog Explorer. Enable eligible Data Quality Monitoring early after the healthy baseline; native anomaly detection requires actual table activity history.

Runtime validation in the target workspace is pending. See https://docs.databricks.com/aws/en/delta/selective-overwrite for the write strategy.
