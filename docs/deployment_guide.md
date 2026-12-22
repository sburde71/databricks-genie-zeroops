# Deploy the lab

Follow the first three steps in the [README](../README.md) first. The bundle looks up one existing triggered Silver pipeline by name. Use a dedicated workspace or sandbox. The fixed catalog and table names must belong to the lab. Deploying the jobs does not deploy the source files to GitHub, create a workspace connection, create the Silver pipeline or enable Genie ZeroOps.

## 1. Verify the inputs

Use a reviewed Git branch in your own fork for remediation exercises. Confirm the same branch is checked out in the Databricks Git folder that supplies the Silver pipeline. Set up Git credentials in Databricks and authenticate the CLI with your workspace profile. Keep credentials outside Git. Inspect [the job settings](lakeflow_orchestration.md) if a pipeline lookup fails.

## 2. Validate with your fork

Run from the repository root using PowerShell. Replace OWNER and REPOSITORY with your trusted fork. Check the validated Git sources before deploying either job.

```powershell
databricks auth login --host https://YOUR-WORKSPACE-HOST --profile zeroops
$env:BUNDLE_VAR_git_url = "https://github.com/OWNER/REPOSITORY.git"
$env:BUNDLE_VAR_git_branch = "main"
databricks bundle validate -t dev -p zeroops
databricks bundle deploy -t dev -p zeroops
databricks bundle run -t dev -p zeroops financial_trade_processing_job
```

If a monitor was already created by hand, check its owner and ID before deploying a new copy. Avoid duplicate jobs, duplicate alerts and conflicting updates. No schedule is included. Review usage and stop any unrelated compute.

## 3. Check a healthy run

Verify the job commit and Bronze, Silver and Gold outputs. Check [Silver](../tests/validate_silver.sql) and [Gold](../tests/validate_gold.sql) for the same date. Follow [Incident 3](incident_03_incomplete_delivery.md) to prepare seven earlier healthy dates. Only then run the independent monitor.

```powershell
databricks bundle run -t dev -p zeroops financial_trade_completeness_monitor
```

## Cleanup

Pause schedules, disable lab monitoring and remove the dedicated notification destination when finished. Inspect bundle-managed jobs before removing them. The external Silver pipeline, tables, volume, backups and Git folder have separate lifecycles. Never use a broad catalog deletion on shared infrastructure.
