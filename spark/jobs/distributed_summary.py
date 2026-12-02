"""Phase 2 - Job 3: Tong hop phan tan tren Spark & dong bo 2 chieu Hive <-> PostgreSQL.

Doc:  bigdata.clickstream_events + bigdata.orders
Ghi:  /warehouse/daily_summary/ -> Hive bigdata.daily_summary
      va PostgreSQL public.pipeline_summary (truncate + overwrite)
"""

from __future__ import annotations

import argparse
import time

from pyspark.sql import functions as F

from common import (
    HDFS_DAILY_SUMMARY,
    PG_JDBC_URL,
    build_spark,
    ensure_hive_database,
    make_run_id,
    pg_properties,
    write_audit,
)


def main() -> None:
    parser = argparse.ArgumentParser(description="Distributed summary on Spark + sync to Postgres")
    parser.add_argument("--run-id", default=make_run_id("spark_summary"), help="Run ID ghi audit")
    args = parser.parse_args()

    t0 = time.monotonic()
    spark = build_spark("biglearning-distributed-summary")
    try:
        ensure_hive_database(spark)

        clickstream_df = spark.table("bigdata.clickstream_events").select(
            F.col("event_date"),
            F.col("event_type"),
            F.col("price").cast("double").alias("price"),
        )

        orders_df = spark.table("bigdata.orders").select(
            F.to_date("event_time").alias("event_date"),
            F.col("event_type"),
            F.col("price").cast("double").alias("price"),
        )

        all_events = clickstream_df.unionByName(orders_df).filter(
            F.col("event_date").isNotNull() & F.col("event_type").isNotNull()
        )

        summary_df = (
            all_events.groupBy("event_date", "event_type")
            .agg(
                F.count("*").cast("bigint").alias("event_count"),
                F.round(F.sum("price"), 2).cast("decimal(16,2)").alias("total_amount"),
            )
            .withColumn("updated_at", F.current_timestamp())
            .orderBy("event_date", "event_type")
        )

        spark.sql(
            f"""
            CREATE EXTERNAL TABLE IF NOT EXISTS bigdata.daily_summary (
                event_date   DATE,
                event_type   STRING,
                event_count  BIGINT,
                total_amount DECIMAL(16, 2),
                updated_at   TIMESTAMP
            )
            STORED AS PARQUET
            LOCATION '{HDFS_DAILY_SUMMARY}'
            """
        )

        summary_df.coalesce(1).write.mode("overwrite").insertInto(
            "bigdata.daily_summary",
            overwrite=True,
        )

        hive_summary = spark.table("bigdata.daily_summary")
        out_count = hive_summary.count()

        # Dong bo bang tong hop nho sang PostgreSQL (truncate=true giu nguyen PK)
        (
            hive_summary.write.format("jdbc")
            .option("url", PG_JDBC_URL)
            .option("dbtable", "public.pipeline_summary")
            .option("user", pg_properties()["user"])
            .option("password", pg_properties()["password"])
            .option("driver", pg_properties()["driver"])
            .option("truncate", "true")
            .mode("overwrite")
            .save()
        )

        duration = time.monotonic() - t0
        write_audit(
            spark,
            args.run_id,
            "phase2_distributed_summary",
            "bigdata.daily_summary & public.pipeline_summary",
            None,
            out_count,
            duration,
            "SUCCESS",
            f"location={HDFS_DAILY_SUMMARY}, pg_table=public.pipeline_summary",
        )
        print(
            f"[distributed_summary] HOAN TAT: summary_rows={out_count:,}, "
            f"duration={duration:.2f}s"
        )
    except Exception as exc:
        duration = time.monotonic() - t0
        try:
            write_audit(
                spark,
                args.run_id,
                "phase2_distributed_summary",
                "bigdata.daily_summary & public.pipeline_summary",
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
