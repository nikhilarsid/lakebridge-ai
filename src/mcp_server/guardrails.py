"""Fail-closed SQL validation for a small curated analytics surface."""

import sqlglot
from sqlglot import exp
from sqlglot.errors import OptimizeError, ParseError
from sqlglot.optimizer.scope import traverse_scope

from src.migration.contracts import TABLES

ALLOWED_FUNCTIONS = {
    "AND",
    "OR",
    "NOT",
    "COUNT",
    "SUM",
    "AVG",
    "MIN",
    "MAX",
    "COALESCE",
    "CAST",
    "TRY_CAST",
    "ROUND",
    "ABS",
    "LOWER",
    "UPPER",
    "DATE",
    "DATE_TRUNC",
    "EXTRACT",
    "CURRENT_DATE",
    "IF",
    "CASE",
    "NULLIF",
    "LENGTH",
    "CONCAT",
    "ROW_NUMBER",
    "RANK",
}


def safe_sql(sql: str, local: bool, max_rows: int = 200) -> str:
    if not sql.strip() or len(sql) > 12_000 or not 1 <= max_rows <= 200:
        raise ValueError("Invalid SQL length or result limit")
    try:
        statements = sqlglot.parse(sql, read="bigquery")
    except ParseError as error:
        raise ValueError("Invalid SQL") from error
    if len(statements) != 1 or not isinstance(statements[0], exp.Select):
        raise ValueError("Only one SELECT statement is permitted")
    statement = statements[0]
    ctes = {cte.alias_or_name.lower() for cte in statement.find_all(exp.CTE)}
    if ctes & set(TABLES):
        raise ValueError("CTEs cannot challenge published table names")
    for node in statement.walk():
        if isinstance(node, (exp.DDL, exp.DML, exp.Command, exp.Into, exp.Parameter)):
            raise ValueError("Unsupported SQL expression")
        if isinstance(node, exp.Table):
            if (
                node.db
                or node.catalog
                or not isinstance(node.this, exp.Identifier)
                or node.name.lower() not in set(TABLES) | ctes
            ):
                raise ValueError("Only unqualified published tables and CTEs are permitted")
        if isinstance(node, exp.Func):
            name = node.name.upper() if isinstance(node, exp.Anonymous) else node.sql_name()
            if name not in ALLOWED_FUNCTIONS:
                raise ValueError(f"Function not permitted: {name}")
        if isinstance(node, exp.With) and node.args.get("recursive"):
            raise ValueError("Recursive queries are not permitted")
    # Resolve CTE visibility within each lexical scope. A nested CTE name must never
    # authorize a physical table of the same name outside that CTE's scope.
    try:
        for scope in traverse_scope(statement):
            for _, source in scope.selected_sources.values():
                if isinstance(source, exp.Table) and source.name.lower() not in TABLES:
                    raise ValueError("Query references a non-published physical table")
    except OptimizeError as error:
        raise ValueError("Invalid or ambiguous SQL scope") from error
    if not any(t.name.lower() in TABLES for t in statement.find_all(exp.Table)):
        raise ValueError("Query must reference a published table")
    limit = statement.args.get("limit")
    if limit:
        amount = limit.expression
        if not isinstance(amount, exp.Literal) or not amount.is_int or int(amount.this) < 0:
            raise ValueError("LIMIT must be a nonnegative integer")
        max_rows = min(max_rows, int(amount.this))
    statement = statement.limit(max_rows)
    return statement.sql(dialect="duckdb" if local else "bigquery")
