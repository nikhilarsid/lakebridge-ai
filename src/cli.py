"""Run a single stage or a complete batch on local Spark or Databricks."""

import argparse
import re

from src.config import Settings, configure_logging
from src.migration.load import migrate
from src.migration.reconcile import reconcile
from src.pipelines.data_quality import enforce_gate, run_checks
from src.pipelines.medallion import bronze, gold, silver
from src.pipelines.spark import spark_session

STAGES = ("bronze", "silver", "gold", "dq", "load", "reconcile")


def run(config: Settings, batch: str, stage: str = "all") -> None:
    if not re.fullmatch(r"[0-9]{3,}", batch) or int(batch) < 1:
        raise ValueError("Batch must be a positive zero-padded integer (e.g. 001)")
    spark = spark_session(config)

    def quality() -> None:
        enforce_gate(run_checks(spark, config, batch))

    actions = {
        "bronze": lambda: bronze(spark, config, batch),
        "silver": lambda: silver(spark, config, batch),
        "gold": lambda: gold(spark, config, batch),
        "dq": quality,
        "load": lambda: migrate(spark, config, batch),
        "reconcile": lambda: reconcile(spark, config, batch),
    }
    try:
        for name in STAGES if stage == "all" else (stage,):
            actions[name]()
    finally:
        if config.local:
            spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", choices=[*STAGES, "all"])
    parser.add_argument("--batch", required=True)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--local", action="store_true")
    mode.add_argument("--cloud", action="store_true")
    args = parser.parse_args()
    overrides = {"local": True} if args.local else {"local": False} if args.cloud else {}
    configure_logging()
    run(Settings(**overrides), args.batch, args.stage)


if __name__ == "__main__":
    main()
