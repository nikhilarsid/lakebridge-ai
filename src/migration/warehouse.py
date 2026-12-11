"""Local DuckDB warehouse and BigQuery adapter. Queries use a bounded read-only identity."""

from pathlib import Path
from typing import Any

from src.config import Settings
from src.migration.contracts import DUCK_TYPES, TABLES, validate_schema


class Warehouse:
    def __init__(self, config: Settings):
        self.config = config
        if config.local:
            import duckdb

            self.duckdb = duckdb
            self.database = config.path("warehouse.duckdb")
            Path(self.database).parent.mkdir(parents=True, exist_ok=True)
        else:
            from google.cloud import bigquery

            self.bq = bigquery
            self.client = bigquery.Client(project=config.project, location=config.location)

    def qualified(self, table: str) -> str:
        if table not in TABLES:
            raise ValueError("Unknown table")
        if self.config.local:
            return table
        return f"{self.config.project}.{self.config.dataset}.{table}"

    def load(self, table: str, parquet_glob: str) -> None:
        qualified = self.qualified(table)
        if self.config.local:
            with self.duckdb.connect(self.database) as conn:
                description = conn.execute(
                    "DESCRIBE SELECT * FROM read_parquet(?)", [parquet_glob]
                ).fetchall()
                validate_schema(table, {r[0]: DUCK_TYPES.get(r[1], r[1]) for r in description})
                conn.execute(
                    f"CREATE OR REPLACE TABLE {qualified} AS SELECT * FROM read_parquet(?)",
                    [parquet_glob],
                )
            return
        contract = TABLES[table]
        dataset = self.bq.Dataset(f"{self.config.project}.{self.config.dataset}")
        dataset.location = self.config.location
        self.client.create_dataset(dataset, exists_ok=True)
        target = self.bq.Table(
            qualified,
            schema=[self.bq.SchemaField(col, kind) for col, kind in contract.columns.items()],
        )
        if contract.partition:
            target.time_partitioning = self.bq.TimePartitioning(field=contract.partition)
        target.clustering_fields = list(contract.clusters)
        self.client.create_table(target, exists_ok=True)
        validate_schema(table, self.schema(table))
        remote = self.client.get_table(qualified)
        partition = remote.time_partitioning.field if remote.time_partitioning else None
        if (
            partition != contract.partition
            or tuple(remote.clustering_fields or []) != contract.clusters
        ):
            raise ValueError(f"Physical table layout mismatch for {qualified}")
        job_config = self.bq.LoadJobConfig(
            source_format=self.bq.SourceFormat.PARQUET,
            write_disposition=self.bq.WriteDisposition.WRITE_TRUNCATE,
            schema=target.schema,
        )
        self.client.load_table_from_uri(parquet_glob, qualified, job_config=job_config).result()

    def schema(self, table: str) -> dict[str, str]:
        qualified = self.qualified(table)
        if self.config.local:
            with self.duckdb.connect(self.database, read_only=True) as conn:
                description = conn.execute(f"DESCRIBE {qualified}").fetchall()
                return {r[0]: DUCK_TYPES.get(r[1], r[1]) for r in description}
        return {
            field.name: {"INTEGER": "INT64"}.get(field.field_type, field.field_type)
            for field in self.client.get_table(qualified).schema
        }

    def query(self, sql: str, limit: int = 200) -> list[dict[str, Any]]:
        """Internal query executor. Untrusted SQL must first pass guardrails."""
        if self.config.local:
            with self.duckdb.connect(
                self.database, read_only=True, config={"enable_external_access": "false"}
            ) as conn:
                cursor = conn.execute(sql)
                columns = [column[0] for column in cursor.description]
                return [dict(zip(columns, row)) for row in cursor.fetchmany(limit)]
        dataset = f"{self.config.project}.{self.config.dataset}"
        dry = self.bq.QueryJobConfig(dry_run=True, use_query_cache=False, default_dataset=dataset)
        estimate = self.client.query(sql, job_config=dry).total_bytes_processed or 0
        if estimate > self.config.max_bytes:
            raise ValueError(f"Query exceeds {self.config.max_bytes} byte budget")
        job_config = self.bq.QueryJobConfig(
            default_dataset=dataset, maximum_bytes_billed=self.config.max_bytes
        )
        job = self.client.query(sql, job_config=job_config)
        try:
            return [dict(row) for row in job.result(timeout=60, max_results=limit)]
        except TimeoutError:
            job.cancel()
            raise
