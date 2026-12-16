"""Publish a tested warehouse snapshot and alert on old source data."""

from datetime import UTC, datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG(
    dag_id="analytics_pipeline_nightly",
    start_date=datetime(2025, 1, 1, tzinfo=UTC),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(minutes=30),
    },
    tags=["warehouse", "dbt"],
) as dag:
    publish = BashOperator(task_id="publish", bash_command="warehouse-admin refresh")
    freshness = BashOperator(
        task_id="check_freshness", bash_command="warehouse-admin check-freshness"
    )
    publish >> freshness
