"""Export pinned Gold batch snapshots as Parquet, then load contract tables."""

import logging
from pathlib import Path

from pyspark.sql import SparkSession

from src.config import Settings
from src.migration.contracts import SPARK_TYPES, TABLES, validate_schema
from src.migration.warehouse import Warehouse
from src.pipelines.medallion import read_delta

LOGGER = logging.getLogger(__name__)


def source_path(config: Settings, batch: str, table: str) -> str:
    return (
        config.path("audit", table) if table == "dq_metrics" else config.path("gold", batch, table)
    )


def migrate(spark: SparkSession, config: Settings, batch: str) -> None:
    warehouse = Warehouse(config)
    for table, contract in TABLES.items():
        frame = read_delta(spark, source_path(config, batch, table))
        validate_schema(
            table, {name: SPARK_TYPES.get(dtype, dtype) for name, dtype in frame.dtypes}
        )
        export = (
            config.path("exports", batch, table)
            if config.local
            else f"gs://{config.bucket}/lakebridge/exports/{batch}/{table}"
        )
        if config.local:
            export = str(Path(export).resolve())
        frame.select(*contract.columns).write.mode("overwrite").parquet(export)
        warehouse.load(table, f"{export}/part-*.parquet")
        LOGGER.info("migrated table=%s batch=%s", table, batch)
