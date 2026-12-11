"""Published schemas shared by the warehouse, reconciliation and query layer."""

from dataclasses import dataclass


@dataclass(frozen=True)
class Contract:
    columns: dict[str, str]
    partition: str | None
    clusters: tuple[str, ...]


TABLES = {
    "customer_mart": Contract(
        {
            "customer_id": "STRING",
            "segment": "STRING",
            "city": "STRING",
            "source": "STRING",
            "account_count": "INT64",
            "balance_cents": "INT64",
            "transaction_count": "INT64",
            "spend_cents": "INT64",
            "snapshot_date": "DATE",
        },
        "snapshot_date",
        ("customer_id", "segment"),
    ),
    "transaction_mart": Contract(
        {
            "transaction_id": "STRING",
            "account_id": "STRING",
            "customer_id": "STRING",
            "event_date": "DATE",
            "channel": "STRING",
            "amount_cents": "INT64",
            "segment": "STRING",
            "city": "STRING",
        },
        "event_date",
        ("customer_id", "channel"),
    ),
    "dq_metrics": Contract(
        {
            "batch": "STRING",
            "entity": "STRING",
            "source": "STRING",
            "check_name": "STRING",
            "observed": "INT64",
            "threshold": "INT64",
            "severity": "STRING",
            "status": "STRING",
        },
        None,
        ("batch", "entity"),
    ),
}
SPARK_TYPES = {"string": "STRING", "bigint": "INT64", "int": "INT64", "date": "DATE"}
DUCK_TYPES = {"VARCHAR": "STRING", "BIGINT": "INT64", "INTEGER": "INT64", "DATE": "DATE"}


def validate_schema(name: str, actual: dict[str, str]) -> None:
    expected = TABLES[name].columns
    if actual != expected:
        raise ValueError(f"Schema mismatch for {name}: expected={expected}, actual={actual}")
