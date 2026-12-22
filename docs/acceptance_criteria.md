# Acceptance criteria and evidence

Use this checklist for a fresh workspace and record the actual results locally.

| Gate | Pass condition |
|---|---|
| Foundation | Reviewed development branch, no secrets, Git authentication and branch rules verified |
| Baseline | 10,000 trades, 100 securities, valid keys and attributes, exact Silver and Gold reconciliation |
| Replay | Reprocessing same date and seed preserves business counts and values |
| Deployment | Bundle validation/deploy succeeds, correct Git source and task dependencies verified |
| Scope | Only intended project assets monitored; instructions loaded |
| Code incident | Autonomous insight matches injected schema change, with log/code evidence |
| PR remediation | Approved feature branch/PR, reviewed diff, no unintended changes, correct code deployed |
| Data incident | Duplicate reference causes explicit failure, evidence traces upstream issue; data restored without weakening checks |
| Lineage | Observed supported dependencies and downstream impact documented |
| Completeness job | Processing succeeds on 1,500 trades, monitor fails at 8,000 minimum, both pass after restoration |
| Native anomaly (conditional) | Learned baseline, successful incomplete run, native DQM anomaly and ZeroOps insight observed |
| Verification (conditional) | Executed verification evidence distinguished from suggested verification |
| Recovery | Successful run and independent data reconciliation; observe automatic resolution where applicable |
| Collaboration (conditional) | Slack delivery/filtering and shared inbox behavior validated without leaking data |
| Release | Reproducible instructions, actual costs and latency, sanitized evidence, cleanup documented |

## Experiment record template

Scenario; git revision; job/pipeline run ID (sanitize before public release); fault injected; baseline check; failure time (UTC); insight time (UTC); root cause expected/observed; evidence; instructions disclosure; verification performed; remediation authorized; recovery time; reconciliation result; incident status; compute/billing observation; limitations.

Record failures as failures. Do not manufacture cost savings or guarantee beta capabilities. Keep actual results separate from illustrative data.
