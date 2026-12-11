"""Audit raw anomalies without suppressing critical curated integrity failures."""

from dataclasses import dataclass

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from scripts.generate_data import ENTITIES
from src.config import Settings
from src.pipelines.medallion import read_delta
from src.pipelines.spark import exists


@dataclass(frozen=True)
class Metric:
    batch: str
    entity: str
    source: str
    check_name: str
    observed: int
    threshold: int
    severity: str
    status: str


def run_checks(spark: SparkSession, config: Settings, batch: str) -> list[Metric]:
    metrics: list[Metric] = []

    def record(
        entity: str,
        source: str,
        name: str,
        observed: int,
        threshold: int = 0,
        severity: str = "WARN",
    ) -> None:
        metrics.append(
            Metric(
                batch,
                entity,
                source,
                name,
                observed,
                threshold,
                severity,
                "FAIL" if observed > threshold else "PASS",
            )
        )

    for entity, key in ENTITIES.items():
        raw = read_delta(spark, config.path("bronze", batch, entity))
        for row in (
            raw.groupBy("source")
            .agg(
                F.count("*").alias("total"),
                F.countDistinct(key).alias("distinct"),
                F.sum(F.when(F.col(key).isNull(), 1).otherwise(0)).alias("missing"),
            )
            .collect()
        ):
            record(entity, row.source, "raw_duplicate_keys", row.total - row.missing - row.distinct)
            record(entity, row.source, "missing_key", row.missing, severity="ERROR")
        if entity == "customers":
            for row in (
                raw.groupBy("source")
                .agg(
                    F.sum(F.when(F.col("profile.email").isNull(), 1).otherwise(0)).alias("missing")
                )
                .collect()
            ):
                # CORE email is optional, CRM email is required.
                if row.source == "CRM":
                    record(entity, row.source, "required_email_missing", row.missing)
        previous = f"{int(batch) - 1:03}"
        previous_path = config.path("bronze", previous, entity)
        if int(batch) > 1 and exists(spark, previous_path):
            previous_raw = read_delta(spark, previous_path)
            metadata = ("_source_file", "_batch", "_ingested_at")
            # Compare full nested Spark data types, ignoring ingestion metadata and field order.
            prior_schema = dict(previous_raw.drop(*metadata).dtypes)
            current_schema = dict(raw.drop(*metadata).dtypes)
            changed_fields = sum(
                prior_schema.get(name) != current_schema.get(name)
                for name in prior_schema.keys() | current_schema.keys()
            )
            record(entity, "ALL", "schema_drift", changed_fields)
            prior = previous_raw.count()
            actual = raw.count()
            record(
                entity,
                "ALL",
                "volume_change_exceeds_50_percent",
                int(abs(actual - prior) > prior * 0.5),
            )
        curated = read_delta(spark, config.path("silver", entity))
        row = curated.agg(
            F.count("*").alias("total"), F.countDistinct(key).alias("distinct")
        ).first()
        record(
            entity,
            "ALL",
            "silver_duplicate_or_null_key",
            row.total - row.distinct,
            severity="ERROR",
        )
    for child, parent, fk in [
        ("customers", "locations", "location_id"),
        ("financial_accounts", "customers", "customer_id"),
        ("transactions", "financial_accounts", "account_id"),
    ]:
        child_df = read_delta(spark, config.path("silver", child))
        parent_df = read_delta(spark, config.path("silver", parent)).select(fk)
        orphan_count = child_df.join(parent_df, fk, "left_anti").count()
        record(child, "ALL", "orphan_" + fk, orphan_count, severity="ERROR")
    audit = spark.createDataFrame(
        [tuple(m.__dict__.values()) for m in metrics],
        "batch string, entity string, source string, check_name string, observed long, "
        "threshold long, severity string, status string",
    )
    path = config.path("audit", "dq_metrics")
    (
        audit.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"batch = '{batch}'")
        .save(path)
    )
    return metrics


def enforce_gate(metrics: list[Metric]) -> None:
    failed = [m for m in metrics if m.status == "FAIL" and m.severity == "ERROR"]
    if failed:
        raise RuntimeError(f"Data quality gate rejected {failed}")
