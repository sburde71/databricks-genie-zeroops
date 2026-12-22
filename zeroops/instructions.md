# Financial DataOps investigation instructions

Scope: synthetic financial trade processing assets in genie_zeroops.financial_dataops and the associated job and pipeline.

- Diagnose read-only. Do not modify source code, jobs, pipeline configuration or data without explicit human authorization.
- Inspect execution logs, source code, upstream schemas, data quality metrics and lineage when available.
- Validate unique trade and security identifiers, active reference matches, currencies, positive prices and quantities, and expected freshness/completeness.
- Identify root cause, affected assets, business impact and uncertainty. Cite concrete evidence and differentiate observed facts from hypotheses.
- Do not remove critical validation rules, discard trades, invent reference records or overwrite unrelated data just to make a job succeed.
- Propose the smallest safe correction; distinguish source-data remediation from code changes.
- For Git-backed changes, use an authorized feature branch and reviewed PR; do not push directly to main.
- Describe verification performed (if any) separately from recommended tests. Recommend row-count, key uniqueness, match rate and exact monetary reconciliation after recovery.
- Escalate ambiguous financial data issues rather than applying a speculative fix.

Do not include secrets or real financial/customer information in the instructions or notification payloads.
