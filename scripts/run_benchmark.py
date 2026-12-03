#!/usr/bin/env python3
"""Script do benchmark he thong BigLearning (Phase 4).

Thu thap tu dong:
  1. Dung luong & so block HDFS: /raw/clickstream vs /warehouse/*.
  2. Tai nguyen container hien tai: `docker stats --no-stream`.
  3. Thoi gian chay 3 Spark job voi 1 Spark Worker.
  4. (Tuy chon) Scale ngang `--scale spark-worker=2`, do lai thoi gian va scale ve 1.

Chay (khi Docker Desktop dang bat va Phase 1-3 da co du lieu):
    python scripts/run_benchmark.py
    python scripts/run_benchmark.py --skip-scale
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
import time
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent

SPARK_JOBS = [
    ("ingest_to_parquet.py", "/opt/spark-apps/jobs/ingest_to_parquet.py"),
    ("sync_postgres_to_hive.py", "/opt/spark-apps/jobs/sync_postgres_to_hive.py"),
    ("distributed_summary.py", "/opt/spark-apps/jobs/distributed_summary.py"),
]


def run_cmd(cmd: list[str], check: bool = True) -> subprocess.CompletedProcess[str]:
    proc = subprocess.run(
        cmd,
        cwd=ROOT_DIR,
        text=True,
        encoding="utf-8",
        errors="replace",
        capture_output=True,
    )
    if check and proc.returncode != 0:
        raise RuntimeError(
            f"Lenh that bai ({proc.returncode}): {' '.join(cmd)}\n"
            f"STDERR: {proc.stderr.strip()}"
        )
    return proc


def measure_spark_suite(label: str) -> list[tuple[str, float]]:
    """Chay 3 Spark job va do thoi gian wall-clock tung job."""
    results: list[tuple[str, float]] = []
    for name, container_job in SPARK_JOBS:
        t0 = time.monotonic()
        run_cmd(
            [
                "docker",
                "compose",
                "exec",
                "-T",
                "spark-master",
                "/opt/spark/bin/spark-submit",
                "--properties-file",
                "/opt/spark-apps/conf/spark-defaults.conf",
                "--jars",
                "/opt/spark-apps/jars/postgresql-42.7.14.jar",
                container_job,
                "--run-id",
                f"bench_{label}",
            ]
        )
        elapsed = time.monotonic() - t0
        results.append((name, elapsed))
        print(f"  [{label}] {name}: {elapsed:.2f}s")
    return results


def main() -> int:
    parser = argparse.ArgumentParser(description="Benchmark HDFS, docker stats va Spark 1 vs 2 workers")
    parser.add_argument(
        "--skip-scale",
        action="store_true",
        help="Bo qua buoc scale 2 Spark workers (chi do HDFS, stats va 1 worker)",
    )
    args = parser.parse_args()

    print("=== 1. DUNG LUONG & BLOCK HDFS ===")
    du_out = run_cmd(
        ["docker", "compose", "exec", "-T", "namenode", "hdfs", "dfs", "-du", "-h", "/raw", "/warehouse"]
    ).stdout
    print(du_out.strip())

    for path in ("/raw/clickstream", "/warehouse/clickstream_parquet"):
        fsck_out = run_cmd(
            ["docker", "compose", "exec", "-T", "namenode", "hdfs", "fsck", path, "-files", "-blocks"]
        ).stdout
        blocks_m = re.search(r"Total blocks \(validated\):\s*(\d+)", fsck_out)
        files_m = re.search(r"Total files:\s*(\d+)", fsck_out)
        print(
            f"- {path}: files={files_m.group(1) if files_m else '?'}, "
            f"blocks={blocks_m.group(1) if blocks_m else '?'}, "
            f"status={'HEALTHY' if 'HEALTHY' in fsck_out else 'CHECK'}"
        )

    print("\n=== 2. DOCKER STATS (NO-STREAM) ===")
    stats_out = run_cmd(
        [
            "docker",
            "stats",
            "--no-stream",
            "--format",
            "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}",
        ]
    ).stdout
    print(stats_out.strip())

    print("\n=== 3. BENCHMARK SPARK (1 WORKER) ===")
    run_1w = measure_spark_suite("1worker")

    run_2w: list[tuple[str, float]] = []
    if not args.skip_scale:
        print("\n=== 4. BENCHMARK SPARK (SCALE 2 WORKERS) ===")
        run_cmd(["docker", "compose", "up", "-d", "--scale", "spark-worker=2"])
        time.sleep(8)
        try:
            run_2w = measure_spark_suite("2workers")
        finally:
            print("[benchmark] Scale tro lai 1 spark-worker...")
            run_cmd(["docker", "compose", "up", "-d", "--scale", "spark-worker=1"])

    print("\n=== TONG HOP MARKDOWN ===")
    print("| Spark Job | 1 Worker (giay) | 2 Workers (giay) | Chenh lech |")
    print("|---|---|---|---|")
    map_2w = dict(run_2w)
    for name, t1 in run_1w:
        if name in map_2w:
            t2 = map_2w[name]
            diff = ((t1 - t2) / t1 * 100.0) if t1 > 0 else 0.0
            print(f"| `{name}` | {t1:.2f}s | {t2:.2f}s | {diff:+.1f}% |")
        else:
            print(f"| `{name}` | {t1:.2f}s | (chua do) | — |")

    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except RuntimeError as err:
        print(f"[run_benchmark] LOI: {err}", file=sys.stderr)
        sys.exit(1)
