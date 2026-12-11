"""Batch-isolated Bronze, version-aware Silver merges and reproducible Gold snapshots."""

import logging

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from scripts.generate_data import ENTITIES
from src.config import Settings

LOGGER = logging.getLogger(__name__)


def read_delta(spark: SparkSession, path: str) -> DataFrame:
    return spark.read.format("delta").load(path)


def save_delta(frame: DataFrame, path: str) -> None:
    frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path)


def bronze(spark: SparkSession, config: Settings, batch: str) -> None:
    for entity in ENTITIES:
        raw = spark.read.json(config.path("raw", batch, entity, "*.json"))
        raw = (
            raw.withColumn("_source_file", F.input_file_name())
            .withColumn("_batch", F.lit(batch))
            .withColumn("_ingested_at", F.current_timestamp())
        )
        save_delta(raw, config.path("bronze", batch, entity))
        LOGGER.info("bronze entity=%s batch=%s", entity, batch)


def normalize(frame: DataFrame, entity: str) -> DataFrame:
    if entity == "customers":
        frame = frame.select(
            "customer_id",
            "source",
            "location_id",
            "updated_at",
            "_batch",
            F.col("profile.email").alias("email"),
            F.col("profile.segment").alias("segment"),
            F.concat_ws("|", "tags").alias("tags"),
        )
    else:
        frame = frame.drop("_ingested_at", "_source_file")
    frame = frame.withColumn("updated_at", F.to_timestamp("updated_at"))
    if entity == "transactions":
        frame = frame.withColumn("event_date", F.to_date("event_date"))
    return frame


def deduplicate(frame: DataFrame, key: str) -> DataFrame:
    # Stable deterministic tie break across retries, then latest event version.
    columns = sorted(frame.columns)
    frame = frame.withColumn("_content_hash", F.sha2(F.to_json(F.struct(*columns)), 256))
    ranking = Window.partitionBy(key).orderBy(
        F.col("updated_at").desc_nulls_last(), F.col("_batch").desc(), F.col("_content_hash").desc()
    )
    return (
        frame.filter(F.col(key).isNotNull() & F.col("updated_at").isNotNull())
        .withColumn("_rank", F.row_number().over(ranking))
        .filter("_rank = 1")
        .drop("_rank")
    )


def silver(spark: SparkSession, config: Settings, batch: str) -> None:
    for entity, key in ENTITIES.items():
        source = deduplicate(
            normalize(read_delta(spark, config.path("bronze", batch, entity)), entity), key
        )
        target = config.path("silver", entity)
        if not DeltaTable.isDeltaTable(spark, target):
            save_delta(source, target)
        else:
            # Per-key event-time watermark (SCD Type 1). Late new keys insert;
            # older versions of existing keys cannot overwrite current data.
            newer = """s.updated_at > t.updated_at OR
              (s.updated_at = t.updated_at AND
                (s._batch > t._batch OR
                 (s._batch = t._batch AND s._content_hash > t._content_hash)))"""
            (
                DeltaTable.forPath(spark, target)
                .alias("t")
                .merge(source.alias("s"), f"t.{key} = s.{key}")
                .whenMatchedUpdateAll(condition=newer)
                .whenNotMatchedInsertAll()
                .execute()
            )
        LOGGER.info("silver entity=%s batch=%s", entity, batch)


def gold(spark: SparkSession, config: Settings, batch: str) -> None:
    entities = {entity: read_delta(spark, config.path("silver", entity)) for entity in ENTITIES}
    customers = entities["customers"].alias("c")
    accounts = entities["financial_accounts"].alias("a")
    locations = entities["locations"].alias("l")
    transactions = entities["transactions"].alias("t")
    txn_mart = (
        transactions.join(accounts, "account_id", "inner")
        .join(customers, F.col("a.customer_id") == F.col("c.customer_id"), "inner")
        .join(locations, F.col("c.location_id") == F.col("l.location_id"), "left")
        .select(
            "transaction_id",
            "account_id",
            F.col("c.customer_id").alias("customer_id"),
            "event_date",
            "channel",
            "amount_cents",
            "segment",
            "city",
        )
    )
    acct_summary = accounts.groupBy("customer_id").agg(
        F.count("*").alias("account_count"), F.sum("balance_cents").alias("balance_cents")
    )
    txn_summary = txn_mart.groupBy("customer_id").agg(
        F.count("*").alias("transaction_count"), F.sum("amount_cents").alias("spend_cents")
    )
    snapshot_date = (
        read_delta(spark, config.path("bronze", batch, "transactions"))
        .agg(F.max(F.to_date("updated_at")))
        .first()[0]
    )
    customer_mart = (
        customers.join(locations, "location_id", "left")
        .select("customer_id", "segment", "city", F.col("c.source").alias("source"))
        .join(acct_summary, "customer_id", "left")
        .join(txn_summary, "customer_id", "left")
        .fillna(0, subset=["account_count", "balance_cents", "transaction_count", "spend_cents"])
        .withColumn("snapshot_date", F.lit(snapshot_date).cast("date"))
    )
    for name, frame in {"customer_mart": customer_mart, "transaction_mart": txn_mart}.items():
        save_delta(frame, config.path("gold", batch, name))
