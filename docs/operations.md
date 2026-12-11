# Operating LakeBridge

## Identity and governance

Separate the migration principal from the analytics principal. The migration principal needs
write access to the export bucket, BigQuery dataset tables and job creation. The agent principal
needs BigQuery Data Viewer on the curated dataset and BigQuery Job User on the billing project.
Grant the Databricks compute identity access only to the LakeBridge GCS prefixes. Configure
Application Default Credentials via workload identity or an attached service account. Keep
authentication out of the repository and never expose raw Bronze/Silver to the agent.

Only curated customer IDs, segments, cities and financial aggregates are published. Source emails
remain in secured Silver storage. In a real enterprise use a restricted Unity Catalog external
location, retention controls, encryption policies, row/column access controls and sensitive data
classification. The provided MCP allowlist is an additional application boundary, not a replacement
for IAM. Set a dataset or project quota, monitor elapsed time and dry-run estimates.

## Batch and retry semantics

Publish files under immutable zero-padded batch IDs, sequentially. Do not change previously
published input. Ensure a single active writer across jobs. Bronze replaces only that batch's
snapshot. Silver uses a per-key event-time watermark with batch and payload hash as tie breakers.
Gold is rebuilt from current state and stored by batch. Audits replace the current batch's
records. Migration replaces warehouse tables on each successful load. Replay the failed stage
before proceeding. Older source versions cannot restore stale Silver rows; don't publish an old
batch after a newer one has been released.

A failed critical check prevents the Airflow load task from running. A failed reconciliation
means the warehouse should not be promoted to consumers. For high-availability environments use
versioned staging datasets and switch consumer views only after reconciliation, with a release
manifest. The demo publishes each table independently and does not promise atomic multi-table
visibility. Aggregate checks detect many discrepancies but are not a row-level equality proof.

## Triage playbook

| Check | Investigation | Response |
|---|---|---|
| required_email_missing | Compare CRM null counts to previous batch and confirm schema | Notify source owner, repair upstream |
| raw_duplicate_keys | Inspect replayed records and their event timestamps | Verify stable Silver merge winner |
| schema_drift | Compare inferred Bronze schema to contract | Review new column before promoting |
| volume_change_exceeds_50_percent | Check file arrival and expected batch population | Confirm incremental extract or recover missing batch |
| orphan_* | Identify missing parent entities | Block publication until fixed |
| silver_duplicate_or_null_key | Verify merge keys and source quality | Block publication and repair |

## Runbook

After a failure, inspect Airflow task logs, the Delta transaction history and the per-batch
reconciliation report. Review the corresponding DQ records. Retry after fixing the root cause,
and preserve report evidence. Cloud alerting uses the configured Airflow email backend; local
execution logs exceptions. For a critical anomaly, do not bypass the quality gate.
