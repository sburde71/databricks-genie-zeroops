# Genie ZeroOps monitoring, Slack and team access

1. In Jobs & Pipelines, identify the actual processing job, completeness monitor and triggered pipeline for this lab. Development deployments may prefix names. Verify IDs in your own workspace. Grant the run identity only the access needed for these assets.
2. Open Genie ZeroOps, review the [investigation instructions](instructions.md) and scope the monitored assets. Use the following request as a starting point.

> Monitor financial_trade_processing_job, financial_trade_completeness_monitor, financial_trade_enrichment_pipeline and eligible tables in genie_zeroops.financial_dataops. Show me the resolved assets before enabling them. Investigate failures read-only. Ask before changing data, code, job settings or permissions. Report evidence and downstream impact. Use pull requests for Git-backed fixes.

3. Check the resolved scope before activating. Run the monitor only once the [prior trading dates](../docs/incident_03_incomplete_delivery.md) are available. It has a manual trigger and reads Bronze independently. Enable native anomaly detection separately if supported and inspect the actual training status and scan results.
4. For Slack, have an authorized administrator configure a dedicated notification destination in the workspace. Enter the webhook only in the secured destination form. Select that destination in the supported notification settings. Send a synthetic test and check for unintended links, records or user details. Keep webhook values out of notebooks, job parameters and Git.
5. Share the project inbox with a lab teammate using the workspace access controls. Confirm the intended incident opens under the teammate's own identity. Review underlying asset permissions independently. Remove test access and notifications after the demo.

For each incident distinguish automatic investigation from manual diagnosis. Review proposed fixes, approved actions and actual validation results separately. Workspace features depend on access and availability.
