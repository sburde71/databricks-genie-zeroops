# Bronze ingestion

Prerequisites: merged source-generation PR, catalog and schema, source notebook completed successfully for the selected date, serverless compute, and required volume/table permissions.

Open src/bronze/ingest_financial_data.py from the Git folder. Set business_date to the same value used in setup/generate_sample_data.py (default 2026-11-30). Run all. Expected healthy output: PASS with 10,000 trades and 100 securities.

Two managed Delta tables are created: genie_zeroops.financial_dataops.bronze_trades and genie_zeroops.financial_dataops.bronze_security_master. The former retains other dates through replaceWhere; the latter represents the current security snapshot. The notebook checks structural schema and source delivery date, adds batch_id and ingested_at, and verifies persisted data against the source using counts and multiset equality. Business rule violations are preserved for Silver; no hard-coded expected row count is enforced in Bronze.

Rerun the same date without modifying source files. Counts and business values must remain unchanged; audit timestamps can change. Inspect the two tables in Catalog Explorer and, optionally, DESCRIBE HISTORY genie_zeroops.financial_dataops.bronze_trades.

Do not run concurrent deliveries or writers. A full reference snapshot is intentional for this POC, not a historical dimension model. The two table writes are individually atomic, not a multi-table transaction; downstream orchestration must wait for successful reconciliation. Replaying an old date also refreshes the current reference snapshot, so use controlled dates and stable synthetic reference attributes. Zero-row deliveries fail rather than delete existing data. Runtime validation in Express remains pending.

Reference: https://docs.databricks.com/aws/en/delta/selective-overwrite
