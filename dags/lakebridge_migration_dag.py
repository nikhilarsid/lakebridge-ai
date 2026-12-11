"""Cloud Composer 2 / Airflow 2.10 DAG for a parameterized Databricks single-task job."""

import logging
import os
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.models.param import Param
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator
from airflow.utils.email import send_email

LOGGER = logging.getLogger(__name__)


def notify_failure(context):
    message = f"{context['task_instance'].task_id} failed: {context.get('exception')}"
    LOGGER.error(message)
    recipient = os.getenv("LAKEBRIDGE_ALERT_EMAIL")
    if recipient:
        send_email(to=recipient, subject="LakeBridge migration failed", html_content=message)


def notify_sla(dag, task_list, blocking_task_list, slas, blocking_tis):
    LOGGER.error(
        "SLA missed: dag=%s tasks=%s blocking=%s", dag.dag_id, task_list, blocking_task_list
    )
    recipient = os.getenv("LAKEBRIDGE_ALERT_EMAIL")
    if recipient:
        send_email(to=recipient, subject="LakeBridge SLA missed", html_content=task_list)


with DAG(
    dag_id="lakebridge_migration",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    render_template_as_native_obj=True,
    params={"batch": Param("001", type="string", pattern="^[0-9]{3,}$")},
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(hours=2),
        "on_failure_callback": notify_failure,
        "sla": timedelta(hours=3),
    },
    sla_miss_callback=notify_sla,
    tags=["data-engineering", "databricks", "bigquery"],
) as dag:
    previous = None
    for stage in ("bronze", "silver", "gold", "dq", "load", "reconcile"):
        task = DatabricksRunNowOperator(
            task_id=stage,
            databricks_conn_id="databricks_default",
            json={
                "job_id": "{{ var.value.lakebridge_databricks_job_id | int }}",
                "job_parameters": {"stage": stage, "batch": "{{ params.batch }}"},
            },
            wait_for_termination=True,
        )
        if previous:
            previous >> task
        previous = task
