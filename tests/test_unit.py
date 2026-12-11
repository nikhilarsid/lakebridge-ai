import pytest

from src.agent.local_agent import plan
from src.agent.retrieval import VectorIndex
from src.config import Settings
from src.mcp_server.guardrails import safe_sql
from src.migration.contracts import TABLES, validate_schema
from src.migration.reconcile import compare
from src.pipelines.data_quality import Metric, enforce_gate


@pytest.mark.parametrize(
    "sql",
    [
        "DROP TABLE customer_mart",
        "SELECT * FROM customer_mart; DELETE FROM customer_mart",
        "SELECT * FROM private.raw.customers",
        "SELECT * FROM information_schema.tables",
        "SELECT * FROM read_csv_auto('/etc/passwd')",
        "SELECT read_blob('/etc/passwd') FROM customer_mart",
        "SELECT * FROM customer_mart LIMIT 1+2",
        "SELECT * FROM customer_mart INTO new_table",
        "WITH customer_mart AS (SELECT * FROM dq_metrics) SELECT * FROM customer_mart",
        "SELECT * FROM customer_mart WHERE customer_id = @variable",
        "SELECT * FROM customer_mart JOIN other_table ON TRUE",
        "SELECT * FROM hidden WHERE EXISTS (WITH hidden AS (SELECT * FROM customer_mart) SELECT * FROM hidden)",
    ],
)
def test_query_rejects_unsafe_sql(sql):
    with pytest.raises(ValueError):
        safe_sql(sql, local=True)


def test_query_bound_and_cte():
    assert "LIMIT 15" in safe_sql("SELECT * FROM customer_mart LIMIT 100", True, 15)
    assert "LIMIT 5" in safe_sql("SELECT * FROM customer_mart LIMIT 5", True, 15)
    assert "WITH" in safe_sql(
        "WITH c AS (SELECT * FROM customer_mart) SELECT COUNT(*) FROM c", True
    )


def test_reconciliation_detects_difference():
    assert compare({"rows": 3, "null_city": 1}, {"rows": 2, "null_city": 1}) == {
        "rows": {"source": 3, "target": 2}
    }
    validate_schema("customer_mart", TABLES["customer_mart"].columns)
    with pytest.raises(ValueError):
        validate_schema("customer_mart", {"customer_id": "INT64"})


def test_dq_gate():
    warn = Metric("002", "customers", "CRM", "required_email_missing", 3, 0, "WARN", "FAIL")
    error = Metric("002", "customers", "CRM", "orphan", 3, 0, "ERROR", "FAIL")
    enforce_gate([warn])
    with pytest.raises(RuntimeError):
        enforce_gate([error])


def test_settings_and_rag():
    with pytest.raises(ValueError):
        Settings(local=False, root="data")
    assert "dq_runbook" in {
        doc.name for doc in VectorIndex().retrieve("required email missing CRM volume anomaly")
    }
    assert "COUNT(*)" in plan("How many customers are there?")
