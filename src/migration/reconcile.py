"""Type, row-count, null-distribution and exact integer checksum reconciliation."""

import json
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.config import Settings
from src.migration.contracts import SPARK_TYPES, TABLES, validate_schema
from src.migration.load import source_path
from src.migration.warehouse import Warehouse
from src.pipelines.medallion import read_delta


def compare(source: dict[str, Any], target: dict[str, Any]) -> dict[str, dict]:
    return {
        key: {"source": value, "target": target.get(key)}
        for key, value in source.items()
        if value != target.get(key)
    }


def spark_stats(frame, columns: dict[str, str]) -> dict[str, Any]:
    aggregates = [F.count("*").alias("rows")]
    for name, kind in columns.items():
        aggregates.append((F.count("*") - F.count(name)).alias("null_" + name))
        if kind == "INT64":
            aggregates.append(F.sum(F.col(name).cast("decimal(38,0)")).alias("sum_" + name))
    return frame.agg(*aggregates).first().asDict()


def warehouse_stats(warehouse: Warehouse, table: str) -> dict[str, Any]:
    aggregates = ["COUNT(*) AS rows"]
    for name, kind in TABLES[table].columns.items():
        aggregates.append(f"COUNT(*) - COUNT({name}) AS null_{name}")
        if kind == "INT64":
            cast = "DECIMAL(38,0)" if warehouse.config.local else "BIGNUMERIC"
            aggregates.append(f"SUM(CAST({name} AS {cast})) AS sum_{name}")
    return warehouse.query(f"SELECT {', '.join(aggregates)} FROM {table}")[0]


def write_report(config: Settings, batch: str, report: dict) -> None:
    json_text = json.dumps(report, indent=2, default=str)
    lines = [f"# Reconciliation — batch {batch}", "", "| Table | Rows | Status |", "|---|---:|---|"]
    for name, info in report["tables"].items():
        lines.append(f"| {name} | {info.get('source', {}).get('rows', '—')} | {info['status']} |")
    lines += ["", "Full metric differences are available in the JSON report."]
    outputs = {"json": json_text, "md": "\n".join(lines) + "\n"}
    if config.local:
        folder = Path(config.path("reports"))
        folder.mkdir(parents=True, exist_ok=True)
        for extension, contents in outputs.items():
            (folder / f"reconcile-{batch}.{extension}").write_text(contents)
    else:
        from google.cloud import storage

        bucket = storage.Client(project=config.project).bucket(config.bucket)
        for extension, contents in outputs.items():
            bucket.blob(f"lakebridge/reports/reconcile-{batch}.{extension}").upload_from_string(
                contents
            )


def reconcile(spark: SparkSession, config: Settings, batch: str) -> dict:
    warehouse = Warehouse(config)
    report: dict[str, Any] = {"batch": batch, "tables": {}}
    for table, contract in TABLES.items():
        try:
            frame = read_delta(spark, source_path(config, batch, table))
            validate_schema(
                table, {name: SPARK_TYPES.get(dtype, dtype) for name, dtype in frame.dtypes}
            )
            validate_schema(table, warehouse.schema(table))
            source = spark_stats(frame, contract.columns)
            target = warehouse_stats(warehouse, table)
            differences = compare(source, target)
            report["tables"][table] = {
                "status": "FAIL" if differences else "PASS",
                "source": source,
                "target": target,
                "differences": differences,
            }
        except Exception as error:
            report["tables"][table] = {"status": "FAIL", "error": str(error)}
    report["status"] = (
        "PASS" if all(t["status"] == "PASS" for t in report["tables"].values()) else "FAIL"
    )
    write_report(config, batch, report)
    if report["status"] != "PASS":
        raise RuntimeError("Reconciliation failed; inspect batch report")
    return report
