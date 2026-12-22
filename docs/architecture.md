# Architecture and engineering decisions

## Logical layout

Catalog: genie_zeroops; schema: financial_dataops. The Bronze tables are bronze_trades and bronze_security_master. Silver is silver_enriched_trades. Gold is gold_trade_exposure.

The processing job (financial_trade_processing_job) runs Bronze ingestion, then the triggered Silver Lakeflow Spark Declarative Pipeline (financial_trade_enrichment_pipeline), then the Gold aggregation. All dependencies must succeed before downstream writes. Unity Catalog lineage is inspected after a healthy run.

The independent financial_trade_completeness_monitor job reads Bronze after processing. It compares the target count to 80% of the median for the previous seven available trading dates. A short delivery can fail this monitor while the writer succeeds.

The generator supplies deterministic, synthetic records per business date and seed. Bronze uses atomic date-scoped replacement for trade batches and a controlled full snapshot for the security master. Silver is a declarative batch materialized result of the Bronze sources; Gold publishes date/portfolio/security/currency-level aggregates. Reprocessing a date must not accumulate duplicates. A failed stage must not be treated as a successful publication.

## Fault injection

- Schema drift: rename the price field only in the isolated synthetic source contract. Design the code fault to occur in a Git-backed notebook task and verify that other stages do not mask it.
- Duplicate reference: inject a duplicate security identifier; an explicit aggregate/cardinality check must fail the Silver pipeline. A row-level uniqueness expectation alone cannot detect global duplicates. Never silently deduplicate or drop trades.
- Completeness: generate a valid 1,500-row batch instead of 10,000. The pipeline can succeed; independent reconciliation against the expected delivery exposes the deficit. Native anomaly detection requires a real learned baseline.

Each scenario needs a repeatable reset and separate baseline. Keep incidents sequential to avoid ambiguous attribution. Capture relevant source state, commits, job runs, insight evidence and validation results. Do not store sensitive workspace metadata in the public repository.

## Governance

ZeroOps monitors only project jobs, pipelines and eligible data assets. Its investigation instructions call for read-only diagnosis, evidence and smallest safe fixes. Git branch protection and PR review are the intended change-control mechanism; verify actual enforcement. Do not assume bundle-synced workspace code is Git-backed. Slack notifications and shared inboxes must not expose confidential details.

## Cost and limitations

Use serverless compute, manual runs and a bounded baseline schedule. No always-on streaming. Enable separately billed monitoring only on intended assets; record observed usage. Disable schedules and monitoring after validation. Sandbox verification, silent anomaly detection, Slack and PR creation are conditional on actual observed behavior.
