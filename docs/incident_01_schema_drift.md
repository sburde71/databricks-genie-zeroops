# Incident 1 — schema drift

The default code already includes the source rename fix. To see the original failure, use the two explicit settings below on an isolated date. The generator controls the file. The job controls what Bronze expects. Neither setting relaxes validation.

| Run | Generator price_column | Job price_contract | Outcome |
| --- | --- | --- | --- |
| Normal setup | execution_price | execution_price | Healthy |
| Replay baseline | trade_price | trade_price | Healthy |
| After injection | Column renamed by the incident notebook | trade_price | Bronze fails |
| After recovery | Leave the renamed source in place | execution_price | Healthy |

1. Pause competing writers and make sure no other incident is active. Use the lab's default date and seed. Run [the generator](../setup/generate_sample_data.py) with `price_column=trade_price`. This replaces both synthetic source folders.
2. Run the processing job with the same date and `price_contract=trade_price` as a one-run override. Confirm success. Set up [ZeroOps monitoring](../zeroops/monitoring_configuration.md).
3. Run [01_schema_drift.py](../incidents/01_schema_drift.py) for that date. Keep the printed backup location. The notebook renames only the source price column to `execution_price`.
4. Run the processing job again with `price_contract=trade_price`. Inspect the Bronze schema mismatch and skipped tasks. Check any ZeroOps insight against the actual diff. Record whether investigation was automatic or manually initiated.
5. Review the fix in [Bronze](../src/bronze/ingest_financial_data.py). The new input still requires the exact decimal type and one price column. It normalizes to the published `trade_price` contract. The recording used a GitHub change. This replay selects the existing fix by returning to the default job parameter.
6. Run the entire job with `price_contract=execution_price`. Confirm Silver and Gold reconciliation. For an actual code change use a branch, review the PR, merge and verify the job commit before rerunning.

If the injection was interrupted, inspect the backup and active directory before doing anything else. Regenerate only the isolated, disposable demo delivery with its original date, seed and intended price column.
