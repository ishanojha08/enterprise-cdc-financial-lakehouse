# Optional orchestration

The default workflow uses explicit `make ingest`, `make models`, `make validate`
commands to keep the local demonstration inspectable. The optional Airflow DAG
in `airflow/dags/cdc_quality_daily.py` models these dependencies and adds retries
and a schedule.

**It is not deployed by Docker Compose**. To enable it, provide an existing
Airflow 2.x instance whose worker has controlled access to a checked-out copy of
the repository and the Docker daemon. Set `CDC_REPO_ROOT` to the checkout path.
The DAG executes the Make targets on the host; do not run it inside the Spark
container. Docker daemon access is highly privileged and unsuitable for
untrusted shared environments.

A production deployment would replace BashOperator/Docker socket access with
managed jobs (KubernetesPodOperator, Spark on Kubernetes, EMR, Databricks,
serverless jobs), central state storage, alerting and role-based access.

**Operational nuance:** `availableNow` is a bounded CDC catch-up, not a
continuous stream. The DAG can run periodically, whereas a real-time target
would use a long-running streaming query and a different checkpoint deployment.
