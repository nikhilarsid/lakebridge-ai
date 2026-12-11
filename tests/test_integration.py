import asyncio
import json

import pytest
from mcp import ClientSession
from mcp.client.stdio import stdio_client

from evals.run_evals import evaluate
from scripts.generate_data import generate
from src.agent.agent import server_params
from src.agent.local_agent import tool_result
from src.config import Settings
from src.migration.load import migrate
from src.migration.reconcile import reconcile
from src.migration.warehouse import Warehouse
from src.pipelines.data_quality import enforce_gate, run_checks
from src.pipelines.medallion import bronze, gold, read_delta, silver
from src.pipelines.spark import spark_session


@pytest.mark.spark
def test_full_two_batch_pipeline(tmp_path):
    config = Settings(local=True, root=str(tmp_path))
    generate(tmp_path, customers=20)
    spark = spark_session(config)
    try:
        for batch in ("001", "002"):
            bronze(spark, config, batch)
            silver(spark, config, batch)
            gold(spark, config, batch)
            metrics = run_checks(spark, config, batch)
            enforce_gate(metrics)
            migrate(spark, config, batch)
            assert reconcile(spark, config, batch)["status"] == "PASS"
        assert any(m.check_name == "required_email_missing" and m.status == "FAIL" for m in metrics)
        assert any(m.check_name == "schema_drift" and m.status == "FAIL" for m in metrics)
        customers = read_delta(spark, config.path("silver", "customers"))
        assert customers.count() == 20
        assert customers.filter("customer_id = 'C000001'").first().email is None
        assert read_delta(spark, config.path("silver", "transactions")).count() == 108
        silver(spark, config, "002")
        assert read_delta(spark, config.path("silver", "transactions")).count() == 108
        # Replaying an older batch cannot undo a later customer update.
        silver(spark, config, "001")
        assert (
            read_delta(spark, config.path("silver", "customers"))
            .filter("customer_id = 'C000001'")
            .first()
            .email
            is None
        )
        warehouse = Warehouse(config)
        assert warehouse.query("SELECT COUNT(*) AS count FROM transaction_mart")[0]["count"] == 108

        async def verify_tools():
            async with stdio_client(server_params(config)) as (read, write):
                async with ClientSession(read, write) as session:
                    await session.initialize()
                    schema = await tool_result(
                        session, "get_table_schema", {"table": "transaction_mart"}
                    )
                    assert schema["columns"]["amount_cents"] == "INT64"
                    anomalies = await tool_result(
                        session, "fetch_dq_anomalies", {"batch": "002", "entity": "customers"}
                    )
                    assert any(
                        row["check_name"] == "required_email_missing" for row in anomalies["rows"]
                    )

        asyncio.run(verify_tools())
        results = asyncio.run(evaluate(config))
        assert all(r["passed"] for r in results), json.dumps(
            [r for r in results if not r["passed"]], default=str
        )
        # Tamper with the local destination and require an actionable mismatch.
        with warehouse.duckdb.connect(warehouse.database) as connection:
            connection.execute("DELETE FROM transaction_mart WHERE transaction_id = 'LATE0'")
        with pytest.raises(RuntimeError, match="Reconciliation failed"):
            reconcile(spark, config, "002")
        report = json.loads((tmp_path / "reports" / "reconcile-002.json").read_text())
        assert report["tables"]["transaction_mart"]["differences"]["rows"] == {
            "source": 108,
            "target": 107,
        }
    finally:
        spark.stop()
