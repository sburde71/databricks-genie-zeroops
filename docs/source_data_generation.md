# Synthetic source delivery

## Run in Databricks
Prerequisites: cloned repository, catalog genie_zeroops, schema financial_dataops, serverless compute, permission to create/use the managed volume (CREATE VOLUME plus applicable usage and file privileges).

Open the source-format notebook setup/generate_sample_data.py in the Git folder, attach serverless compute and Run all. Default widgets: business_date=2026-11-30, trade_count=10000, seed=42, price_column=execution_price. Select trade_price only for the [Incident 1 replay](incident_01_schema_drift.md). The date is a fixed demo date, not today's date.

The notebook creates the managed volume source_data and publishes typed Parquet data at:
- /Volumes/genie_zeroops/financial_dataops/source_data/2026-11-30/equity_trades/
- /Volumes/genie_zeroops/financial_dataops/source_data/2026-11-30/security_master/

Expected PASS: 10,000 unique trades, 100 unique securities, no invalid rows or unmatched securities, DECIMAL(18,4) prices. Review the two sample displays and Catalog Explorer > genie_zeroops > financial_dataops > source_data. No Bronze tables yet. Audit columns batch_id and ingested_at belong to the ingestion stage.

## Design notes
Spark range and salted deterministic hashes avoid dependency on partition order or external APIs. Security IDs are stable across dates for a fixed seed. Trade IDs are date-scoped; same date and seed reproduce the same business data on the same Spark implementation. The trading window is illustrative, not an exchange-calendar simulation. All currencies are USD.

The source volume simulates an external file delivery without another cloud account. It adds no business tables. Parquet overwrite is bounded to the selected date and dataset; it is not a cross-dataset atomic commit. Use sequential runs only and do not start Bronze until the source validation passes. The later job will be responsible for Bronze/Silver/Gold, with source delivery simulated separately. Source generator parameters allow controlled batch sizes; incident execution is deferred until the baseline is verified.

## Validation status
Code review only at initial commit; run in the target Express workspace and capture the PASS line before recording. Native monitoring baseline requires actual table activity later, not this fixed business date.
