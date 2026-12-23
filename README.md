# Databricks Genie ZeroOps Autopilot

**Can a successful job leave 8,500 trades missing?** This lab builds a Lakeflow workflow, reproduces three incidents and tests how an independent completeness check catches a short delivery. All trades and securities are synthetic. Use an isolated Databricks workspace with Unity Catalog and an identity authorized to create these demo assets.

[Watch the Genie ZeroOps walkthrough on YouTube](https://youtu.be/slz7WII6QDc) (1 h 40 min)

Follow the lab from a healthy Lakeflow run through schema drift, duplicate security IDs and an incomplete trade delivery. See what Genie ZeroOps investigates and where a human reviews the recovery plan.

## What runs where

| Stage | Implementation | Result |
| --- | --- | --- |
| Source | [Generate sample data](setup/generate_sample_data.py) | Parquet files for 10,000 trades and 100 securities in a managed volume |
| Bronze | [Ingestion](src/bronze/ingest_financial_data.py) | Validate the source contract and replace one trade date plus the current security snapshot |
| Silver | [Spark Declarative Pipeline](src/silver/enrich_trades.py) | Enrich trades and enforce 16 expectations in a materialized view |
| Gold | [Aggregation](src/gold/aggregate_trade_exposure.py) | Reconcile daily exposure by portfolio, security and currency |
| Monitoring | [Trade completeness](src/monitoring/validate_trade_completeness.py) | Compare Bronze volume with the previous seven available trading dates |
| Investigation | [Scope, Slack and inbox](zeroops/monitoring_configuration.md) · [Instructions](zeroops/instructions.md) | Set up Genie ZeroOps in your workspace and review proposed recovery actions |

The [processing job](resources/financial_trade_processing.job.yml) runs Bronze → Silver → Gold. The [monitor job](resources/financial_trade_completeness_monitor.job.yml) runs independently. Both run on demand. The Silver pipeline is created separately and referenced by the bundle.

## Start here

1. Fork or clone the project into a trusted Databricks Git folder. Confirm that the fixed namespace `genie_zeroops.financial_dataops` is dedicated to this lab. Execute [setup_catalog.sql](setup/setup_catalog.sql) in SQL Editor.
2. Run the generator and then Bronze on serverless with their defaults. Use the same business date throughout. The default is `2026-11-30`. The generator writes `execution_price` and Bronze normalizes it to `trade_price`.
3. [Create and refresh Silver](docs/silver_pipeline.md) from the single source file. Run Gold and confirm PASS in [Silver SQL](tests/validate_silver.sql) and [Gold SQL](tests/validate_gold.sql).
4. [Deploy the two jobs](docs/deployment_guide.md). Set the trusted repository URL and branch for your own fork. Run the processing job, then [configure Genie ZeroOps](zeroops/monitoring_configuration.md).
5. Follow each incident guide separately. Restore and verify the baseline before starting the next one. Prepare trading history before running the independent monitor.

## Follow the tutorial

| Video | Reproduce the scenario | Expected evidence |
| --- | --- | --- |
| 46:37 | [Schema drift](docs/incident_01_schema_drift.md) | A renamed price field breaks the old Bronze contract |
| 55:53 | [Duplicate security](docs/incident_02_duplicate_security.md) | Silver rejects 101 records with 100 distinct IDs |
| 1:21:29 | [Incomplete delivery](docs/incident_03_incomplete_delivery.md) | Processing succeeds with 1,500 trades. The separate monitor fails below 8,000 |

The main branch includes the price rename fix. Follow the replay steps for Incident 1 to reproduce the earlier failure. Incident 3 uses a deterministic Lakeflow Jobs check. Native table anomaly detection has a separate baseline and scan schedule.

## Verification and safety

Run `python -m unittest discover -s tests -v` with Python 3.10+ for local tests. They exercise the monitor SQL using SQLite with a date-literal adapter. Check Spark execution, pipeline updates, permissions, notifications and recovery in Databricks with the [validation checklist](docs/acceptance_criteria.md).

The demo replaces synthetic data in the selected date's folders and refreshes the current security snapshot. Keep concurrent writers stopped. Review backups and approve recovery before changing source data. Do not commit tokens, workspace links, credential files, Slack webhook URLs, screenshots of incidents or real financial data. Keep fixes on branches and merge through pull requests.

[Architecture](docs/architecture.md) · [Data contracts](docs/data_contracts.md) · [Genie ZeroOps documentation](https://docs.databricks.com/aws/en/zeroops/) · [MIT license](LICENSE)
