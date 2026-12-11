"""MCP stdio server. Exposes only curated schemas and constrained read operations."""

import json
from typing import Any

from mcp.server.fastmcp import FastMCP

from src.config import settings
from src.mcp_server.guardrails import safe_sql
from src.migration.contracts import TABLES
from src.migration.warehouse import Warehouse

mcp = FastMCP("lakebridge-read-only")


def json_rows(rows: list[dict]) -> list[dict]:
    return json.loads(json.dumps(rows, default=str))


@mcp.tool()
def get_table_schema(table: str) -> dict[str, Any]:
    """Return column types for one allowed curated table."""
    if table not in TABLES:
        raise ValueError(f"Table must be one of {list(TABLES)}")
    contract = TABLES[table]
    return {
        "table": table,
        "columns": Warehouse(settings()).schema(table),
        "partition": contract.partition,
        "clusters": list(contract.clusters),
    }


@mcp.tool()
def run_bigquery_sql(sql: str, max_rows: int = 100) -> dict[str, Any]:
    """Execute one read-only SELECT over unqualified curated tables, returning bounded rows."""
    config = settings()
    validated = safe_sql(sql, config.local, max_rows)
    return {"sql": validated, "rows": json_rows(Warehouse(config).query(validated, max_rows))}


@mcp.tool()
def fetch_dq_anomalies(batch: str = "", entity: str = "", limit: int = 100) -> dict[str, Any]:
    """List failed data quality checks, optionally filtered by batch or entity."""
    filters = ["status = 'FAIL'"]
    if batch:
        if not batch.isdigit() or len(batch) > 12:
            raise ValueError("Invalid batch")
        filters.append(f"batch = '{batch}'")
    if entity:
        if entity not in {"customers", "financial_accounts", "transactions", "locations"}:
            raise ValueError("Unknown entity")
        filters.append(f"entity = '{entity}'")
    sql = (
        "SELECT * FROM dq_metrics WHERE "
        + " AND ".join(filters)
        + " ORDER BY batch, entity, source, check_name"
    )
    return run_bigquery_sql(sql, limit)


if __name__ == "__main__":
    mcp.run(transport="stdio")
