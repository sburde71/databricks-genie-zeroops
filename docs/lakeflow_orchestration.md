# Lakeflow Jobs orchestration

The bundle deploys the processing job and a separate [completeness monitor](incident_03_incomplete_delivery.md). It references a single existing Silver pipeline. The existing triggered serverless pipeline remains externally managed and is resolved by its unique name (or explicit variable override). This avoids duplicate ownership of the same materialized view. Full pipeline lifecycle migration/binding is intentionally deferred; its current Git-folder source must be kept on the reviewed revision.

## Prerequisites
- Successful Bronze, Silver and Gold baseline; the independent SQL checks should pass.
- Existing financial_trade_enrichment_pipeline with its source file and output catalog/schema verified. Make sure the Git folder points to the reviewed main revision.
- Authenticated current Databricks CLI, GitHub read credential available to the job run identity, workspace access to run the pipeline and create jobs, and Unity Catalog privileges.
- The notebooks currently target the isolated genie_zeroops.financial_dataops namespace. This is not a multi-environment deployment.

## Local deployment (PowerShell)
From the reviewed main branch, first configure the trusted Git URL for both jobs as shown in the [deployment guide](deployment_guide.md). Then run the following commands.

    git switch main
    git pull --ff-only
    databricks auth login --host https://<your-workspace-host> --profile zeroops
    databricks bundle validate -t dev -p zeroops
    databricks bundle deploy -t dev -p zeroops

Inspect validate output before deploying. If the pipeline name is ambiguous or the lookup fails, use the confirmed pipeline ID as an explicit override on both commands:

    databricks bundle validate -t dev -p zeroops --var="silver_pipeline_id=<existing-pipeline-id>"
    databricks bundle deploy -t dev -p zeroops --var="silver_pipeline_id=<existing-pipeline-id>"

Do not substitute an arbitrary pipeline ID. The dev target normally prefixes the job display name. Do not also create a separate UI job or another pipeline for the same target.

## Verify and run
1. Jobs & Pipelines: open the deployed job, verify Git provider, repository, main branch and Git source for both notebooks. Verify the existing Silver pipeline ID. Notebook tasks omit cluster configuration to use serverless; inspect the actual compute settings.
2. Run now with business_date=2026-11-30. The parameter is automatically pushed to the notebook widgets; the Silver task refreshes all current Bronze data and does not accept the date parameter. Its full_refresh flag is false.
3. Confirm Bronze -> Silver -> Gold all succeed, then inspect run Git commit and compare with main. The Silver pipeline source is separately configured and is not part of the job Git snapshot.
4. Run tests/validate_silver.sql and tests/validate_gold.sql in SQL Editor. Do not add a fixed 10,000-volume assertion to the orchestration: the later silent incomplete delivery scenario must be able to succeed.
5. Enable appropriate table quality monitoring after confirming the baseline. Keep schedules off until a deliberate bounded activity plan is agreed. Stop any unnecessary compute.

The source generator is an upstream delivery simulator, not a job task. Including it would regenerate healthy source data and erase deliberate incidents. The job uses success dependencies, zero explicit task retries, queueing and one concurrent run; do not execute separate manual writes concurrently.

Remote Git task source is an intentional demo-specific exception to normal bundle-synced workspace source. Databricks recommends workspace sources for bundles to preserve deployment/source consistency (https://docs.databricks.com/aws/en/dev-tools/bundles/job-task-types). Git-backed jobs allow us to test the ZeroOps Git push workflow; actual availability and permissions still need verification (https://docs.databricks.com/aws/en/zeroops/get-started). A run snapshots the Git branch at its start. After a reviewed fix, check the actual commit for any repair run or start a new full run against the merged revision. Never push directly to main as part of automatic remediation.

Runtime validation and deployment are pending. Bundle destroy affects both bundle-managed jobs, not the externally referenced pipeline; review the proposed deletions before proceeding.
