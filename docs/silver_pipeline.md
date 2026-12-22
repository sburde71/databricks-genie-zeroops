# Silver declarative pipeline

Prerequisites: healthy Bronze tables from src/bronze/ingest_financial_data.py, a clean Git folder on main, serverless Lakeflow Spark Declarative Pipelines with expectations support, and appropriate Unity Catalog permissions (including CREATE MATERIALIZED VIEW on the target schema).

Create an ETL pipeline from an existing source file in Jobs & Pipelines (UI may offer this through New > ETL pipeline). Set:
- Name: financial_trade_enrichment_pipeline
- Source: existing Git folder file src/silver/enrich_trades.py (only this file)
- Default catalog: genie_zeroops
- Default schema: financial_dataops
- Compute: serverless
- Mode: triggered, not continuous
- Edition: Advanced if the UI exposes edition selection (expectations required)
- Configuration: spark.sql.session.timeZone = UTC if configurable; default source catalog/schema match the target.

The file uses pyspark.pipelines (dp) and must run as pipeline source code. Do not run it in a normal notebook. Remove any automatically generated sample transformation from the pipeline source list. Use a dry run if available, then start an update. Do not create a second pipeline managing the same materialized view when deploying the bundle later; bind the existing pipeline to the bundle or adopt it through an explicitly reviewed migration.

Expected graph: bronze_trades and bronze_security_master -> silver_enriched_trades. The output is a Unity Catalog materialized view rather than an ordinary writable Delta table. It reads the complete current Bronze state, so replay and changed snapshots are reflected when refreshed. Reference attributes use the current snapshot, not historical as-of enrichment.

The 16 named expectations fail on critical violations. Trade uniqueness uses a pre-join window; reference uniqueness uses full-snapshot row and distinct-key counts. A left join preserves missing matches, and the full-snapshot audit detects even unreferenced duplicate keys. There is one published Silver dataset; underscore-prefixed technical columns are included to make rule failures diagnosable. Gold should select business columns explicitly. Quantity is bounded at 9,999,999,999 to protect exact DECIMAL(28,4) multiplication; synthetic quantities are much smaller. No fixed 10,000-row count is enforced here: incomplete but otherwise valid batches can succeed for the later silent anomaly demo.

A failing update does not publish invalid rows. Bronze writes are not rolled back by a Silver failure. Last successful Silver data may remain queryable; inspect pipeline status before consuming it. This pipeline assumes nonempty trades (Bronze rejects empty deliveries); row-level expectations are not a standalone empty-input detector.

After a successful update, run tests/validate_silver.sql in SQL Editor. Expect 10,000 rows and unique trade IDs, zero unmatched and exact monetary reconciliation. Inspect pipeline graph, update details, data quality/event log and Catalog Explorer lineage. Fail-on-violation expectations do not record pass/fail metrics the same way warn/drop expectations do; absence of metrics is not evidence that a constraint did not execute. The duplicate failure will be demonstrated later, not now.

Runtime validation remains pending in Express.

References:
- https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-expectations
- https://docs.databricks.com/aws/en/ldp/configure-pipeline
- https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-materialized-view
