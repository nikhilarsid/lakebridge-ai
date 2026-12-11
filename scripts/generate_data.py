"""Deterministic synthetic enterprise data with a second, deliberately dirty batch."""

import argparse
import json
import random
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

ENTITIES = {
    "customers": "customer_id",
    "financial_accounts": "account_id",
    "transactions": "transaction_id",
    "locations": "location_id",
}


def generate(root: Path, customers: int = 200, seed: int = 42) -> None:
    if customers < 20:
        raise ValueError("At least 20 customers required for anomaly scenarios")
    rng = random.Random(seed)
    first: dict[str, list[dict]] = {entity: [] for entity in ENTITIES}
    for i, city in enumerate(["Pune", "Mumbai", "Hyderabad", "Bengaluru"], 1):
        first["locations"].append(
            dict(location_id=f"L{i}", city=city, source="CRM", updated_at="2025-01-01T00:00:00Z")
        )
    for i in range(1, customers + 1):
        cid, aid = f"C{i:06}", f"A{i:06}"
        source = "CRM" if i % 2 else "CORE"
        first["customers"].append(
            dict(
                customer_id=cid,
                source=source,
                profile={
                    "email": f"customer{i}@example.test",
                    "segment": rng.choice(["retail", "premium"]),
                },
                tags=["digital", "active"],
                location_id=f"L{1 + i % 4}",
                updated_at="2025-01-01T00:00:00Z",
            )
        )
        first["financial_accounts"].append(
            dict(
                account_id=aid,
                customer_id=cid,
                source="CORE",
                balance_cents=rng.randrange(10000, 1000000),
                updated_at="2025-01-01T00:00:00Z",
            )
        )
        for j in range(5):
            first["transactions"].append(
                dict(
                    transaction_id=f"T{i:06}-{j}",
                    account_id=aid,
                    source="CORE",
                    amount_cents=rng.randrange(100, 25000),
                    event_date=f"2025-01-{j + 1:02}",
                    channel=rng.choice(["card", "upi", "web"]),
                    updated_at="2025-01-06T00:00:00Z",
                )
            )
    second: dict[str, list[dict]] = {entity: [] for entity in ENTITIES}
    for row in first["customers"][:20]:
        changed = dict(row, updated_at="2025-01-08T00:00:00Z", loyalty_tier="silver")
        changed["profile"] = dict(row["profile"])
        if row["source"] == "CRM":
            changed["profile"]["email"] = None
        second["customers"].append(changed)
    second["customers"].append(dict(second["customers"][0]))
    second["customers"].append(dict(first["customers"][0], updated_at="2024-12-01T00:00:00Z"))
    for i, row in enumerate(first["transactions"][:8]):
        second["transactions"].append(
            dict(
                row,
                transaction_id=f"LATE{i}",
                event_date="2025-01-02",
                updated_at="2025-01-08T00:00:00Z",
            )
        )
    second["transactions"].append(dict(second["transactions"][0]))
    second["financial_accounts"].append(
        dict(
            first["financial_accounts"][0], balance_cents=120000, updated_at="2025-01-08T00:00:00Z"
        )
    )
    second["locations"].append(dict(first["locations"][0], updated_at="2025-01-08T00:00:00Z"))
    for batch, data in [("001", first), ("002", second)]:
        for entity, rows in data.items():
            folder = root / "raw" / batch / entity
            folder.mkdir(parents=True, exist_ok=True)
            (folder / "records.json").write_text(
                "".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8"
            )
            pq.write_table(pa.Table.from_pylist(rows), folder / "records.parquet")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("data"))
    parser.add_argument("--customers", type=int, default=200)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    generate(args.root, args.customers, args.seed)
