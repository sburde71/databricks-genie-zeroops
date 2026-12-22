# Original planning notes

This is the historical plan. Follow the [README](../README.md) for the current two-job lab and incident guides.

Target: one approximately 60-minute educational video. Scope: one synthetic financial use case, four persistent business tables, one Lakeflow Job and one triggered Silver declarative pipeline. No external market APIs, streaming infrastructure, custom AI agents or dashboards.

| Phase | Deliverables | Exit gate |
|---|---|---|
| 0 — Feasibility (passed) | Express smoke test, scoped monitoring, autonomous RCA, authorized fix, repair and automatic resolution | Evidence captured; remove smoke-test monitoring |
| 1 — Foundation | Private repository, develop branch, contracts, architecture, runbook and catalog setup | Review foundation PR; verify Git authentication and branch protection |
| 2 — Data pipeline | Deterministic generator, Bronze ingestion, Silver declarative enrichment and expectations, Gold aggregates, reconciliation | Healthy baseline passes; repeatable batch writes |
| 3 — Orchestration | Serverless job, pipeline task, bundle, Git source, manual and bounded scheduled runs | Validate bundle and execute healthy job; begin actual table activity history |
| 4 — ZeroOps setup | Selective monitoring of project assets, business instructions, permissions, notification destination | Active scope and correct instructions; no unrelated assets monitored |
| 5 — Incidents | Schema drift, duplicate security reference, conditional silent completeness anomaly | Capture autonomous insights, evidence, remediation, recovery and closure |
| 6 — Enterprise operations | GitHub PR workflow, verification evidence, workspace remediation recap, Slack, shared inbox, governance | Test each planned integration; label unavailable behavior |
| 7 — Publish | Evidence, costs, reproducible docs, recording, sanitized public repository and cleanup | No secrets; record actual results and limitations |

## Recording outline

00–04 intro; 04–10 pipeline and deployment; 10–17 ZeroOps configuration; 17–25 schema drift RCA; 25–34 GitHub remediation and recovery; 34–44 upstream data issue; 44–52 conditional silent anomaly; 52–56 notifications/collaboration; 56–60 results, governance, costs and limitations.

If an optional capability cannot be reproduced, explain the documented behavior and finish earlier. Do not represent a proposed sandbox test as executed or imply an approval control exists before it is observed. The initial workspace remediation action authorized edits and repair before the final review control in our smoke test.

## Development sequence

Implement contracts and data generation first, then Bronze, Silver, Gold and tests; validate the entire pipeline before fault injection. Start Data Quality Monitoring as soon as the monitored table exists and is healthy. A historical date column alone is not proof of a learned activity baseline.
