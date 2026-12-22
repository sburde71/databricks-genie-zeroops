# Incident 3 — when the processing job succeeds with a short delivery

The tutorial uses a [separate monitoring job](../resources/financial_trade_completeness_monitor.job.yml). It reads daily counts in Bronze. A valid subset can pass Silver expectations and reconcile perfectly in Gold, even when the upstream file is incomplete.

## Prepare the baseline

Use the default target date `2026-11-30` throughout, or change the date consistently across source, processing, monitor and validation SQL. First restore Incident 2, complete a healthy run for the target date and pause concurrent writers.

1. Check Bronze for at least seven earlier distinct dates with healthy counts. On a fresh setup, use [prepare_daily_delivery.py](../setup/prepare_daily_delivery.py) once per missing day in the Databricks Git folder. Example dates are November 17, 18, 19, 20, 23, 24 and 25 of 2026. Use ISO dates and select `confirm_write=yes` only for a new synthetic day. Skip existing dates. The helper runs the generator and Bronze, replacing the current security snapshot with the same synthetic reference data. Alternatively run those two notebooks manually on each fresh day.
2. Run the processing job again for the target date. Enable the monitor job in [the ZeroOps scope](../zeroops/monitoring_configuration.md). Run the monitor for the same target date and expect a pass. Both jobs are manual.
3. The [monitor](../src/monitoring/validate_trade_completeness.py) takes the most recent `lookback_days=7` earlier dates present in Bronze. It excludes future dates and the target, and rounds the median times `minimum_ratio=0.80` up to a whole trade. A 10,000 median gives an 8,000 minimum. A missing target counts as zero. Too little history causes a separate setup error. Historical gaps are skipped, so this is a volume check for a specified date, not a trading calendar.

## Inject, investigate and recover

1. With writers idle, run [03_incomplete_delivery.py](../incidents/03_incomplete_delivery.py) with `action=inspect`. Verify 10,000 rows, then choose `inject` for the same date. Keep the original backup. The deterministic subset contains 1,500 trades.
2. Run the full processing job. Verify all three stages succeed. Run the independent monitor. Expect a failure with 1,500 actual trades. Inspect the job log and ZeroOps inbox. Identify where the shortfall first appears before authorizing a restore. A low count alone does not prove who changed the source.
3. After approval, run the incident notebook with `action=restore`. It checks the backup's date, unique IDs and size, verifies the active subset against the backup, saves the incomplete evidence and checks the restored copy. Stop if checks fail. Parquet directory replacement is non-atomic.
4. Rerun processing before rerunning the monitor. Verify 10,000 source, Bronze and Silver trades, reconcile Gold totals using [the SQL checks](../tests/validate_gold.sql), and confirm the monitor passes. Review the insight status.

Native Data Quality Monitoring is optional. A scan and learned baseline are needed to demonstrate a native table alert. Loading earlier business dates does not create historical commits. Report native evidence separately from the deterministic monitor result.
