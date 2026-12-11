# LakeBridge AI

A reproducible enterprise data migration from Databricks Delta Lake to BigQuery, with a
governed, tool-using analytics agent. The project simulates Customer 360 and transaction
data, including realistic ingestion failures, and verifies migration integrity before reporting
results.

![CI](https://github.com/nikhilarsid/lakebridge-ai/actions/workflows/ci.yml/badge.svg)

## Architecture

```mermaid
flowchart TD
  S["Synthetic sources"] --> B["Bronze Delta"]
  B --> L["Silver Delta · version merge"]
  L --> G["Gold customer and transaction marts"]
  B --> Q["Data quality audit"]
  L --> Q
  G --> D{"DQ gate"}
  Q --> D
  D -->|Pass| E["Parquet export · GCS"]
  D -->|Error| X["Failure alert"]
  E --> W["BigQuery / DuckDB"]
  W --> R["Reconciliation"]
  G --> R
  Q --> R
  R -->|Mismatch| X
  W --> M["Read-only MCP server"]
  K["Schema and runbook vector index"] --> A["Google ADK / Vertex AI"]
  M --> A
  A --> U["Analyst and evaluation suite"]
```

Airflow orchestrates all six stages in a single active run. The local CLI executes the same
Spark transformations and migration contracts with a DuckDB warehouse in place of BigQuery.
The cloud agent uses Vertex AI. Offline analytics uses a deterministic planner and the same
MCP protocol, SQL guardrails and execution evaluator.

## Repository structure

```text
lakebridge-ai/
├── .github/workflows/ci.yml
├── .env.example
├── .gitignore
├── Makefile
├── pyproject.toml
├── scripts/
│   ├── generate_data.py
│   └── run_stage.py
├── src/
│   ├── config.py
│   ├── cli.py
│   ├── pipelines/
│   │   ├── spark.py
│   │   ├── medallion.py
│   │   └── data_quality.py
│   ├── migration/
│   │   ├── contracts.py
│   │   ├── load.py
│   │   ├── warehouse.py
│   │   └── reconcile.py
│   ├── mcp_server/
│   │   ├── server.py
│   │   └── guardrails.py
│   └── agent/
│       ├── retrieval.py
│       ├── local_agent.py
│       └── agent.py
├── dags/lakebridge_migration_dag.py
├── sql/bigquery_ddl/
│   ├── customer_mart.sql
│   ├── transaction_mart.sql
│   └── dq_metrics.sql
├── evals/run_evals.py
├── tests/
│   ├── test_unit.py
│   └── test_integration.py
└── docs/operations.md
```

## Local quickstart

Requires Python 3.11 or 3.12, Java 17, and internet access for the initial Python package
and Delta JVM dependency downloads. No paid cloud credentials or model API key needed.

```bash
git clone https://github.com/nikhilarsid/lakebridge-ai.git
cd lakebridge-ai
python -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[dev]'
cp .env.example .env
export SPARK_LOCAL_IP=127.0.0.1

python -m scripts.generate_data --customers 20
python -m src.cli --local --batch 001 all
python -m src.cli --local --batch 002 all
python -m src.agent.agent --local "Count transactions by channel."
python -m evals.run_evals --local
ruff check .
pytest -q
```

Alternatively run `make demo` (200 customers by default), `make eval`, and `make test`.
The DQ gate fails on ERROR-level integrity failures. The intentionally dirty records are
audited as WARN-level failures so the cleaned marts can be migrated.

On first launch Spark resolves Delta Lake JVM artifacts. If Maven resolution is blocked,
download the matching jars from Maven Central and specify their paths:

```bash
mkdir -p /tmp/lakebridge-jars
curl -fL https://repo.maven.apache.org/maven2/io/delta/delta-spark_2.12/3.3.2/delta-spark_2.12-3.3.2.jar -o /tmp/lakebridge-jars/delta-spark.jar
curl -fL https://repo.maven.apache.org/maven2/io/delta/delta-storage/3.3.2/delta-storage-3.3.2.jar -o /tmp/lakebridge-jars/delta-storage.jar
export LAKEBRIDGE_DELTA_JARS=/tmp/lakebridge-jars/delta-spark.jar,/tmp/lakebridge-jars/delta-storage.jar
```

## Data and migration design

| Layer | Implementation |
|---|---|
| Source | Customers, financial accounts, transactions, locations; JSON Lines and Parquet |
| Bronze | Immutable input batch, raw inferred schema, ingestion timestamp, file lineage |
| Silver | Nested customer profile, flattened tags, deterministic deduplication, SCD Type 1 Delta merge |
| Gold | Customer-level balances/spend and transaction-level facts |
| DQ | Source-aware email completeness, duplicate keys, schema drift, volume changes, parent integrity |
| Export | Batch-addressed Parquet files; GCS for cloud, filesystem for local |
| Warehouse | BigQuery date partitioning and clustering, equivalent DuckDB contract locally |
| Reconciliation | Strict schema, row counts, null counts for every column, exact integer sums |

Currency values are stored as integer cents, so money aggregation avoids floating-point rounding.
Event-time merging retains fresh customer versions, rejects stale updates, and accepts late
transactions with new keys. Fields introduced via drift remain in Bronze until deliberately
included in Silver's schema contract.

### Measured local sample

Two batches, seed 42, 20 customers. The second batch introduces CRM email nulls, duplicate
transactions and customer keys, a new loyalty field, eight late transactions and a volume change.

| Reconciled table | Delta rows | DuckDB rows | Result |
|---|---:|---:|---|
| customer_mart | 20 | 20 | PASS |
| transaction_mart | 108 | 108 | PASS |
| dq_metrics | 44 | 44 | PASS |

The DQ metrics table is also reconciled. JSON and Markdown reports are created under
`data/reports/reconcile-002.*`, including per-column null counts and numeric checksum differences.
An integration test deliberately deletes a destination transaction and checks that reconciliation
returns a failure report.

## Governed AI agent

The cloud agent uses Google ADK with a Vertex AI Gemini model and a real stdio MCP connection.
A local hashed vector index retrieves relevant schema documents, business terms and anomaly
runbooks. The retrieved reference text is injected into the agent instruction.

| MCP tool | Purpose |
|---|---|
| get_table_schema | Inspect only published curated table metadata |
| run_bigquery_sql | Parse one SELECT, allowlist tables/functions, limit returned rows, dry-run cost |
| fetch_dq_anomalies | Return failed checks filtered by batch and entity |

No raw PII or unrestricted SQL is exposed. The cloud query runner enforces dry-run bytes and
maximum bytes billed. The DuckDB connection is read-only and disables external file access.
The offline planner supports a finite set of common aggregate and triage intents. It is useful
for testing without a model but does not represent Gemini's capabilities.

### Evaluation

The harness runs 20 prompts against independent reference queries and compares unordered
result multisets (numeric tolerance of 0.000001). It reports query execution accuracy, not prose
quality. Examples include spend by segment, channel counts, date-filtered transactions, and
anomaly investigation.

| Execution mode | Prompts | Result |
|---|---:|---|
| Local offline planner (DuckDB + MCP) | 20 | 20/20 (100%) |
| Vertex AI ADK + BigQuery | 20 | Requires deployed cloud environment |

The local benchmark is from a synthetic controlled fixture. It is not a general model accuracy
or enterprise scale benchmark. Full results are written to `reports/evaluation.json`.

## Cloud deployment

1. Provision a GCP project with BigQuery, Cloud Storage, and Vertex AI enabled. Create a GCS
   bucket in a compatible location and a Databricks workspace/cluster with access to that bucket.
2. Set the following configuration on the Databricks compute environment and on the agent
   host. Use a dedicated service account or workload identity; locally use
   `gcloud auth application-default login`. The agent uses a separate read-only identity.

   ```dotenv
   LAKEBRIDGE_LOCAL=false
   LAKEBRIDGE_ROOT=gs://YOUR_BUCKET/lakebridge
   LAKEBRIDGE_PROJECT=your-gcp-project
   LAKEBRIDGE_DATASET=lakebridge
   LAKEBRIDGE_LOCATION=US
   LAKEBRIDGE_BUCKET=YOUR_BUCKET
   LAKEBRIDGE_VERTEX_LOCATION=us-central1
   LAKEBRIDGE_MODEL=gemini-2.5-flash
   LAKEBRIDGE_MAX_BYTES=100000000
   ```

3. Generate and upload synthetic inputs.

   ```bash
   python -m scripts.generate_data
   gcloud storage cp --recursive data/raw gs://YOUR_BUCKET/lakebridge/
   ```

4. On Databricks use a compatible runtime with Spark and Delta built in (e.g. DBR 16.4 LTS).
   Build the repo wheel with `python -m pip wheel --no-deps . -w dist`. Install the wheel
   without overriding the runtime's Spark/Delta packages, plus pydantic-settings,
   google-cloud-bigquery, and google-cloud-storage. Install PyArrow if needed. Configure
   attached service-account GCS access and Application Default Credentials. The cloud
   session uses Databricks' own Spark and Delta runtime.
5. Create one Databricks Python script job pointing at `scripts/run_stage.py` in the repository
   and set job-level parameters `stage` and `batch`. Set the task argument list to
   `["{{job.parameters.stage}}", "--cloud", "--batch", "{{job.parameters.batch}}"]`.
   Set max concurrent runs to one. The migration creates dataset/tables if absent using
   the same contracts as `sql/bigquery_ddl` (replace PROJECT/DATASET for manual DDL).
6. In Cloud Composer 2 with Airflow 2.10 and a compatible Databricks provider, configure
   the connection `databricks_default`, variable `lakebridge_databricks_job_id`, and
   optional `LAKEBRIDGE_ALERT_EMAIL` with an Airflow email backend. Upload
   `dags/lakebridge_migration_dag.py`. Trigger with `{"batch":"001"}`, then `002`.
   Each stage has two retries and a two-hour timeout. SLA callback settings are available
   for scheduled runs; manual runs are covered by task timeout and failure callback.
7. On the agent host use `pip install -e '.[cloud]'`, configure the same project/dataset
   with read-only credentials, and run:
   ```bash
   python -m src.agent.agent "What is total transaction amount in cents?"
   python -m evals.run_evals
   ```

Refer to [operations and governance](docs/operations.md) for IAM separation, retry semantics,
and release limitations. See also the [Databricks GCS guide](https://docs.databricks.com/gcp/en/connect/storage/gcs),
[Databricks job parameter reference](https://docs.databricks.com/gcp/en/jobs/parameter-use),
and [Airflow Databricks RunNowOperator](https://airflow.apache.org/docs/apache-airflow-providers-databricks/stable/operators/run_now.html).

## Validation boundaries

The local Spark + Delta → DuckDB path, reconciliation and real MCP transport are exercised
with synthetic data. Cloud deployment requires provisioned resources and has not been
executed against a live Databricks workspace, BigQuery project, Composer instance or Vertex AI
endpoint as part of this repository's local verification. For a production rollout, add
environment-specific IAM, deploy-time integration checks, cost/load tests, and versioned
warehouse release promotion as outlined in the operations guide.
