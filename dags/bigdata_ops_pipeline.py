"""DAG dieu phoi van hanh he thong Big Data (Phase 3 - BigLearning).

Luong 6 task van hanh (chay song song 2 nhanh Spark duoi LocalExecutor):
    check_cluster_health
      >> verify_hdfs_raw
      >> [spark_raw_to_parquet, spark_sync_postgres]
      >> spark_distributed_summary
      >> verify_hive_and_audit
"""

from __future__ import annotations

import logging
import os
import time
from datetime import datetime, timedelta
from typing import Any

import docker
import psycopg2
from airflow.decorators import dag, task
from airflow.models.param import Param

logger = logging.getLogger("bigdata_ops_pipeline")

CORE_CONTAINERS = (
    "namenode",
    "datanode",
    "postgres-db",
    "hive-metastore",
    "hive-server",
    "spark-master",
)

SPARK_SUBMIT_PREFIX = [
    "/opt/spark/bin/spark-submit",
    "--properties-file",
    "/opt/spark-apps/conf/spark-defaults.conf",
    "--jars",
    "/opt/spark-apps/jars/postgresql-42.7.14.jar",
]


def _pg_conn():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres-db"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "ecommerce"),
        user=os.getenv("POSTGRES_USER", "admin"),
        password=os.getenv("POSTGRES_PASSWORD", "adminpassword"),
    )


def _insert_audit(
    run_id: str,
    stage: str,
    target: str,
    rows_in: int | None,
    rows_out: int | None,
    duration_sec: float,
    status: str,
    note: str,
) -> None:
    with _pg_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO public.pipeline_audit
                    (run_id, stage, target, rows_in, rows_out, duration_sec, status, note)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (run_id, stage, target, rows_in, rows_out, duration_sec, status, note[:1000]),
            )
        conn.commit()


def _on_task_failure(context: dict[str, Any]) -> None:
    """Callback tu dong ghi su co vao bang public.pipeline_audit khi task fail."""
    ti = context.get("task_instance")
    dag_run = context.get("dag_run")
    exc = context.get("exception")
    run_id = dag_run.run_id if dag_run else "unknown"
    task_id = ti.task_id if ti else "unknown"
    try_num = ti.try_number if ti else 0
    duration = float(ti.duration or 0.0) if ti else 0.0
    note = f"try_number={try_num}, error={exc}"
    try:
        _insert_audit(
            run_id=run_id,
            stage=f"airflow_{task_id}",
            target=task_id,
            rows_in=None,
            rows_out=None,
            duration_sec=duration,
            status="FAILED",
            note=note,
        )
    except Exception as audit_err:
        logger.warning("Khong ghi duoc audit khi task fail: %s", audit_err)


def _exec_in_container(container_name: str, cmd: list[str] | str) -> str:
    """Chay lenh ben trong container qua /var/run/docker.sock va stream log."""
    client = docker.from_env()
    container = client.containers.get(container_name)
    exec_obj = client.api.exec_create(container.id, cmd)
    chunks: list[str] = []
    for raw in client.api.exec_start(exec_obj["Id"], stream=True):
        text = raw.decode("utf-8", errors="replace")
        chunks.append(text)
        for line in text.splitlines():
            if line.strip():
                logger.info("[%s] %s", container_name, line)

    exit_code = client.api.exec_inspect(exec_obj["Id"]).get("ExitCode", 1)
    output = "".join(chunks)
    if exit_code != 0:
        raise RuntimeError(
            f"Lenh trong container '{container_name}' that bai (ExitCode={exit_code}): {cmd}"
        )
    return output


@dag(
    dag_id="bigdata_ops_pipeline",
    description="Dieu phoi luu tru HDFS, Spark Parquet/JDBC va kiem chung Hive/Postgres",
    start_date=datetime(2026, 11, 23),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "biglearning",
        "retries": 2,
        "retry_delay": timedelta(seconds=20),
        "on_failure_callback": _on_task_failure,
    },
    params={
        "simulate_failure": Param(
            False,
            type="boolean",
            description="Dat True de gia lap loi o task check_cluster_health nham test retry & audit",
        ),
    },
    tags=["biglearning", "phase3", "ops"],
)
def bigdata_ops_pipeline() -> None:
    @task
    def check_cluster_health(**context: Any) -> dict[str, Any]:
        t0 = time.monotonic()
        dag_run = context["dag_run"]
        run_id = dag_run.run_id
        conf = dag_run.conf or {}
        simulate_failure = bool(
            conf.get("simulate_failure", context["params"].get("simulate_failure", False))
        )
        if simulate_failure:
            raise RuntimeError(
                "Gia lap loi chu dong (simulate_failure=True) de kiem thu co che retry & audit."
            )

        client = docker.from_env()
        statuses: dict[str, str] = {}
        for name in CORE_CONTAINERS:
            c = client.containers.get(name)
            c.reload()
            statuses[name] = c.status
            if c.status != "running":
                raise RuntimeError(f"Container '{name}' khong o trang thai running: {c.status}")

        with _pg_conn() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1;")
                cur.fetchone()

        duration = time.monotonic() - t0
        _insert_audit(
            run_id=run_id,
            stage="airflow_check_cluster_health",
            target="cluster",
            rows_in=len(CORE_CONTAINERS),
            rows_out=len(CORE_CONTAINERS),
            duration_sec=duration,
            status="SUCCESS",
            note=f"containers_running={len(CORE_CONTAINERS)}",
        )
        return {"run_id": run_id, "containers": statuses}

    @task
    def verify_hdfs_raw(**context: Any) -> dict[str, Any]:
        t0 = time.monotonic()
        run_id = context["dag_run"].run_id

        ls_out = _exec_in_container("namenode", ["hdfs", "dfs", "-ls", "/raw/clickstream"])
        hdfs_files = [
            line.split()[-1]
            for line in ls_out.splitlines()
            if ".log" in line and line.strip().startswith("-")
        ]
        if not hdfs_files:
            raise RuntimeError("Khong tim thay file .log nao trong HDFS /raw/clickstream")

        with _pg_conn() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT count(*) FROM public.orders_raw;")
                orders_count = int(cur.fetchone()[0])

        if orders_count <= 0:
            raise RuntimeError("Bang public.orders_raw dang rong (0 dong)")

        duration = time.monotonic() - t0
        _insert_audit(
            run_id=run_id,
            stage="airflow_verify_hdfs_raw",
            target="/raw/clickstream & public.orders_raw",
            rows_in=len(hdfs_files),
            rows_out=orders_count,
            duration_sec=duration,
            status="SUCCESS",
            note=f"hdfs_log_files={len(hdfs_files)}, orders_raw={orders_count}",
        )
        return {"hdfs_log_files": len(hdfs_files), "orders_raw_rows": orders_count}

    @task
    def spark_raw_to_parquet(**context: Any) -> str:
        run_id = context["dag_run"].run_id
        _exec_in_container(
            "spark-master",
            [
                *SPARK_SUBMIT_PREFIX,
                "/opt/spark-apps/jobs/ingest_to_parquet.py",
                "--run-id",
                run_id,
            ],
        )
        return "bigdata.clickstream_events"

    @task
    def spark_sync_postgres(**context: Any) -> str:
        run_id = context["dag_run"].run_id
        _exec_in_container(
            "spark-master",
            [
                *SPARK_SUBMIT_PREFIX,
                "/opt/spark-apps/jobs/sync_postgres_to_hive.py",
                "--run-id",
                run_id,
            ],
        )
        return "bigdata.orders"

    @task
    def spark_distributed_summary(**context: Any) -> str:
        run_id = context["dag_run"].run_id
        _exec_in_container(
            "spark-master",
            [
                *SPARK_SUBMIT_PREFIX,
                "/opt/spark-apps/jobs/distributed_summary.py",
                "--run-id",
                run_id,
            ],
        )
        return "bigdata.daily_summary"

    @task
    def verify_hive_and_audit(**context: Any) -> dict[str, Any]:
        t0 = time.monotonic()
        run_id = context["dag_run"].run_id

        beeline_out = _exec_in_container(
            "hive-server",
            [
                "beeline",
                "-u",
                "jdbc:hive2://localhost:10000",
                "--silent=true",
                "--showHeader=false",
                "--outputformat=tsv2",
                "-e",
                "SELECT count(*), sum(event_count) FROM bigdata.daily_summary;",
            ],
        )
        hive_line = next(
            (ln.strip() for ln in beeline_out.splitlines() if "\t" in ln),
            "",
        )
        if not hive_line:
            raise RuntimeError(f"Khong parse duoc ket qua Hive beeline: {beeline_out}")
        parts = hive_line.split("\t")
        hive_rows = int(parts[0])
        hive_events = int(parts[1])

        with _pg_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT count(*), coalesce(sum(event_count), 0) FROM public.pipeline_summary;"
                )
                pg_rows, pg_events = cur.fetchone()
                pg_rows = int(pg_rows)
                pg_events = int(pg_events)

        if hive_rows != pg_rows or hive_events != pg_events:
            raise RuntimeError(
                f"Lech du lieu Hive vs Postgres: "
                f"Hive=({hive_rows}, {hive_events}) != Postgres=({pg_rows}, {pg_events})"
            )

        duration = time.monotonic() - t0
        _insert_audit(
            run_id=run_id,
            stage="phase3_dag_complete",
            target="bigdata.daily_summary & public.pipeline_summary",
            rows_in=hive_rows,
            rows_out=pg_rows,
            duration_sec=duration,
            status="SUCCESS",
            note=f"summary_rows={pg_rows}, total_events={pg_events}",
        )
        return {
            "run_id": run_id,
            "summary_rows": pg_rows,
            "total_events": pg_events,
        }

    health = check_cluster_health()
    raw_ok = verify_hdfs_raw()
    parquet_done = spark_raw_to_parquet()
    pg_sync_done = spark_sync_postgres()
    summary_done = spark_distributed_summary()
    audited = verify_hive_and_audit()

    health >> raw_ok >> [parquet_done, pg_sync_done] >> summary_done >> audited


bigdata_ops_pipeline()
