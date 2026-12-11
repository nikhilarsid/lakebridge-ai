"""Deterministic offline analytics planner; no model credentials required."""

import re
from typing import Any

from mcp import ClientSession

from src.agent.retrieval import VectorIndex


def plan(question: str) -> str:
    q = question.lower()
    if any(
        word in q
        for word in (
            "anomaly",
            "anomalies",
            "failed",
            "quality",
            "duplicate",
            "drift",
            "missing email",
            "volume change",
        )
    ):
        clauses = ["status = 'FAIL'"]
        if batch := re.search(r"batch\s+(\d+)", q):
            clauses.append(f"batch = '{int(batch[1]):03}'")
        for token, check in [
            ("duplicate", "raw_duplicate_keys"),
            ("drift", "schema_drift"),
            ("missing email", "required_email_missing"),
            ("volume change", "volume_change_exceeds_50_percent"),
        ]:
            if token in q:
                clauses.append(f"check_name = '{check}'")
        if "critical" in q:
            clauses.append("severity = 'ERROR'")
        if "customer" in q:
            clauses.append("entity = 'customers'")
        projection = "COUNT(*) AS value" if "how many" in q or "count" in q else "*"
        order = "" if projection != "*" else " ORDER BY batch, entity, source, check_name"
        return f"SELECT {projection} FROM dq_metrics WHERE {' AND '.join(clauses)}{order}"
    is_txn = any(word in q for word in ("transaction", "channel", "amount", "upi", "card"))
    table = "transaction_mart" if is_txn else "customer_mart"
    metric = (
        "amount_cents"
        if is_txn
        else "balance_cents"
        if "balance" in q
        else "account_count"
        if "account" in q
        else "spend_cents"
    )
    aggregation = (
        "AVG"
        if "average" in q
        else "MAX"
        if "maximum" in q or "largest" in q
        else "SUM"
        if any(word in q for word in ("total", "sum", "spend", "balance"))
        else "COUNT"
    )
    if "how many" in q or "count" in q:
        aggregation = "COUNT"
    if aggregation == "COUNT":
        expression = "COUNT(DISTINCT customer_id)" if is_txn and "customers" in q else "COUNT(*)"
    else:
        expression = f"{aggregation}({metric})"
    groups = ["city", "segment", "channel", "source", "event_date"]
    group = next((g for g in groups if f"by {g}" in q), None)
    where = []
    for term, field in [
        ("premium", "segment"),
        ("retail", "segment"),
        ("pune", "city"),
        ("mumbai", "city"),
        ("hyderabad", "city"),
        ("bengaluru", "city"),
        ("upi", "channel"),
        ("card", "channel"),
        ("web", "channel"),
    ]:
        if re.search(rf"\b{term}\b", q):
            value = term.title() if field == "city" else term
            where.append(f"{field} = '{value}'")
    if date := re.search(r"\b\d{4}-\d{2}-\d{2}\b", q):
        where.append(f"event_date = DATE '{date[0]}'")
    sql = f"SELECT {group + ', ' if group else ''}{expression} AS value FROM {table}"
    if where:
        sql += " WHERE " + " AND ".join(where)
    if group:
        sql += f" GROUP BY {group} ORDER BY {group}"
    if not any(
        word in q
        for word in (
            "count",
            "how many",
            "total",
            "sum",
            "average",
            "maximum",
            "largest",
            "spend",
            "balance",
        )
    ):
        raise ValueError("Offline planner supports aggregate and anomaly questions")
    return sql


async def tool_result(session: ClientSession, name: str, arguments: dict) -> dict[str, Any]:
    result = await session.call_tool(name, arguments)
    if result.isError:
        raise RuntimeError(str(result.content))
    if result.structuredContent is not None:
        return result.structuredContent
    import json

    return json.loads(result.content[0].text)


async def answer(session: ClientSession, question: str) -> dict[str, Any]:
    sql = plan(question)
    result = await tool_result(session, "run_bigquery_sql", {"sql": sql})
    return {"question": question, **result, "context": VectorIndex().context(question)}
