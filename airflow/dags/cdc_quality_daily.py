"""OPTIONAL DAG for a host-based Airflow deployment.

Not started by the default Compose stack. The Airflow worker must have Docker,
permission to use the daemon, and a checkout at CDC_REPO_ROOT. Do not grant
Docker daemon access to an untrusted service. See docs/ORCHESTRATION.md.
"""

from datetime import datetime, timedelta
import os

from airflow import DAG
from airflow.operators.bash import BashOperator

repo_root = os.environ.get("CDC_REPO_ROOT", "/opt/enterprise-cdc-lakehouse")

with DAG(
    dag_id="enterprise_cdc_lakehouse_quality",
    description="Orchestrate CDC Iceberg ingestion, gold marts and quality checks",
    start_date=datetime(2026, 1, 1),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["cdc", "iceberg", "quality"],
) as dag:
    ingest = BashOperator(task_id="ingest", bash_command=f"cd {repo_root} && make ingest")
    models = BashOperator(task_id="models", bash_command=f"cd {repo_root} && make models")
    validate = BashOperator(task_id="validate", bash_command=f"cd {repo_root} && make validate")
    ingest >> models >> validate
