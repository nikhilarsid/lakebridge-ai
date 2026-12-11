"""Compare tool-returned rows with independently specified reference SQL."""

import argparse
import asyncio
import json
from collections import Counter
from decimal import Decimal
from pathlib import Path
from typing import Any

from mcp import ClientSession
from mcp.client.stdio import stdio_client

from src.agent.agent import cloud_answer, server_params
from src.agent.local_agent import answer
from src.config import Settings
from src.migration.warehouse import Warehouse

CASES = [
    ("How many customers are there?", "SELECT COUNT(*) AS value FROM customer_mart"),
    ("How many transactions are there?", "SELECT COUNT(*) AS value FROM transaction_mart"),
    (
        "What is the total transaction amount in cents?",
        "SELECT SUM(amount_cents) AS value FROM transaction_mart",
    ),
    (
        "What is the average transaction amount?",
        "SELECT AVG(amount_cents) AS value FROM transaction_mart",
    ),
    (
        "What is the maximum transaction amount?",
        "SELECT MAX(amount_cents) AS value FROM transaction_mart",
    ),
    (
        "Count transactions by channel.",
        "SELECT channel, COUNT(*) AS value FROM transaction_mart GROUP BY channel",
    ),
    ("Count customers by city.", "SELECT city, COUNT(*) AS value FROM customer_mart GROUP BY city"),
    (
        "Count customers by segment.",
        "SELECT segment, COUNT(*) AS value FROM customer_mart GROUP BY segment",
    ),
    (
        "What is total customer spend by segment?",
        "SELECT segment, SUM(spend_cents) AS value FROM customer_mart GROUP BY segment",
    ),
    (
        "What is total customer balance by city?",
        "SELECT city, SUM(balance_cents) AS value FROM customer_mart GROUP BY city",
    ),
    (
        "How many premium customers are there?",
        "SELECT COUNT(*) AS value FROM customer_mart WHERE segment = 'premium'",
    ),
    (
        "How many transactions occurred in Pune?",
        "SELECT COUNT(*) AS value FROM transaction_mart WHERE city = 'Pune'",
    ),
    (
        "How many UPI transactions occurred?",
        "SELECT COUNT(*) AS value FROM transaction_mart WHERE channel = 'upi'",
    ),
    (
        "How many transactions occurred on 2025-01-02?",
        "SELECT COUNT(*) AS value FROM transaction_mart WHERE event_date = DATE '2025-01-02'",
    ),
    (
        "How many distinct customers are represented in transactions?",
        "SELECT COUNT(DISTINCT customer_id) AS value FROM transaction_mart",
    ),
    (
        "List all data quality anomalies in batch 002.",
        "SELECT * FROM dq_metrics WHERE status = 'FAIL' AND batch = '002'",
    ),
    (
        "How many failed quality checks are in batch 002?",
        "SELECT COUNT(*) AS value FROM dq_metrics WHERE status = 'FAIL' AND batch = '002'",
    ),
    (
        "List missing email anomalies for customers in batch 002.",
        "SELECT * FROM dq_metrics WHERE status = 'FAIL' AND batch = '002' "
        "AND check_name = 'required_email_missing' AND entity = 'customers'",
    ),
    (
        "List schema drift anomalies in batch 002.",
        "SELECT * FROM dq_metrics WHERE status = 'FAIL' AND batch = '002' "
        "AND check_name = 'schema_drift'",
    ),
    (
        "List duplicate key anomalies in batch 002.",
        "SELECT * FROM dq_metrics WHERE status = 'FAIL' AND batch = '002' "
        "AND check_name = 'raw_duplicate_keys'",
    ),
]


def canonical(rows: list[dict[str, Any]]) -> Counter:
    def normalize(value):
        if isinstance(value, (Decimal, int, float)) and not isinstance(value, bool):
            return str(Decimal(str(value)).quantize(Decimal("0.000001")).normalize())
        return str(value) if value is not None else None

    return Counter(
        json.dumps({k: normalize(v) for k, v in row.items()}, sort_keys=True) for row in rows
    )


async def evaluate(config: Settings) -> list[dict]:
    warehouse = Warehouse(config)
    results = []

    async def run_case(question, reference, responder):
        try:
            expected = warehouse.query(reference)
            response = await responder(question)
            actual = response.get("rows")
            correct = isinstance(actual, list) and canonical(actual) == canonical(expected)
            results.append(
                {
                    "question": question,
                    "passed": correct,
                    "sql": response.get("sql"),
                    "expected": expected,
                    "actual": actual,
                }
            )
        except Exception as error:
            results.append({"question": question, "passed": False, "error": str(error)})

    if config.local:
        async with stdio_client(server_params(config)) as (read, write):
            async with ClientSession(read, write) as session:
                await session.initialize()
                for question, reference in CASES:
                    await run_case(question, reference, lambda q: answer(session, q))
    else:
        for question, reference in CASES:
            await run_case(question, reference, lambda q: cloud_answer(config, q))
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--local", action="store_true")
    parser.add_argument("--output", type=Path, default=Path("reports/evaluation.json"))
    args = parser.parse_args()
    config = Settings(**({"local": True} if args.local else {}))
    results = asyncio.run(evaluate(config))
    passed = sum(r["passed"] for r in results)
    print("| # | Prompt | Execution match |")
    print("|---:|---|---|")
    for index, result in enumerate(results, 1):
        print(f"| {index} | {result['question']} | {'PASS' if result['passed'] else 'FAIL'} |")
    print(
        f"\nExecution accuracy ({'offline planner' if config.local else 'Vertex AI ADK'}): "
        f"{passed}/{len(results)} = {passed / len(results):.1%}"
    )
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(results, indent=2, default=str))
    if passed != len(results):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
