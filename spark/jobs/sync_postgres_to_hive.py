"""Phase 2 - Job 2: Dong bo bang PostgreSQL public.orders_raw sang HDFS Parquet & Hive.

Doc:  PostgreSQL public.orders_raw qua JDBC
Ghi:  /warehouse/orders_parquet/
Hive: bigdata.orders
"""

from __future__ import annotations

import argparse
import time

from pyspark.sql import functions as F

from common import (
    HDFS_ORDERS_PARQUET,
    PG_JDBC_URL,
    build_spark,
    ensure_hive_database,
    make_run_id,
    pg_properties,
    write_audit,
)


def main() -> None:
    parser = argparse.ArgumentParser(description="Sync PostgreSQL orders_raw to HDFS Parquet + Hive")
    parser.add_argument("--run-id", default=make_run_id("spark_sync_pg"), help="Run ID ghi audit")
    args = parser.parse_args()

    t0 = time.monotonic()
    spark = build_spark("biglearning-sync-postgres-to-hive")
    try:
        ensure_hive_database(spark)

        props = pg_properties()
        props["fetchsize"] = "10000"

        orders_df = spark.read.jdbc(
            url=PG_JDBC_URL,
            table="public.orders_raw",
            properties=props,
        )

        clean_orders = orders_df.select(
            F.col("event_time").cast("timestamp").alias("event_time"),
            F.col("event_type").cast("string").alias("event_type"),
            F.col("product_id").cast("bigint").alias("product_id"),
            F.col("category_id").cast("bigint").alias("category_id"),
            F.col("category_code").cast("string").alias("category_code"),
            F.col("brand").cast("string").alias("brand"),
            F.col("price").cast("decimal(12,2)").alias("price"),
            F.col("user_id").cast("bigint").alias("user_id"),
            F.col("user_session").cast("string").alias("user_session"),
            F.col("ingested_at").cast("timestamp").alias("ingested_at"),
        )

        spark.sql(
            f"""
            CREATE EXTERNAL TABLE IF NOT EXISTS bigdata.orders (
                event_time    TIMESTAMP,
                event_type    STRING,
                product_id    BIGINT,
                category_id   BIGINT,
                category_code STRING,
                brand         STRING,
                price         DECIMAL(12, 2),
                user_id       BIGINT,
                user_session  STRING,
                ingested_at   TIMESTAMP
            )
            STORED AS PARQUET
            LOCATION '{HDFS_ORDERS_PARQUET}'
            """
        )

        clean_orders.coalesce(4).write.mode("overwrite").insertInto(
            "bigdata.orders",
            overwrite=True,
        )

        out_count = spark.table("bigdata.orders").count()
        duration = time.monotonic() - t0
        write_audit(
            spark,
            args.run_id,
            "phase2_sync_postgres_to_hive",
            "bigdata.orders",
            out_count,
            out_count,
            duration,
            "SUCCESS",
            f"source=public.orders_raw, location={HDFS_ORDERS_PARQUET}",
        )
        print(
            f"[sync_postgres_to_hive] HOAN TAT: rows={out_count:,}, "
            f"duration={duration:.2f}s, table=bigdata.orders"
        )
    except Exception as exc:
        duration = time.monotonic() - t0
        try:
            write_audit(
                spark,
                args.run_id,
                "phase2_sync_postgres_to_hive",
                "bigdata.orders",
                None,
                None,
                duration,
                "FAILED",
                str(exc)[:500],
            )
        except Exception:
            pass
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
