"""Phase 2 - Job 1: Chuyen doi 3.45 GB clickstream log sang Parquet nen Snappy & Hive.

Doc:  /raw/clickstream/clickstream_*.log (khong header, schema tuong minh)
Ghi:  /warehouse/clickstream_parquet/ (partition theo event_date)
Hive: bigdata.clickstream_events
"""

from __future__ import annotations

import argparse
import time

from pyspark.sql import functions as F

from common import (
    CLICKSTREAM_SCHEMA,
    HDFS_CLICKSTREAM_PARQUET,
    HDFS_RAW_CLICKSTREAM,
    build_spark,
    ensure_hive_database,
    make_run_id,
    write_audit,
)


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingest raw clickstream logs to Parquet + Hive")
    parser.add_argument("--input", default=HDFS_RAW_CLICKSTREAM, help="Duong dan HDFS dau vao")
    parser.add_argument("--run-id", default=make_run_id("spark_parquet"), help="Run ID ghi audit")
    args = parser.parse_args()

    t0 = time.monotonic()
    spark = build_spark("biglearning-ingest-to-parquet")
    try:
        ensure_hive_database(spark)

        raw_df = spark.read.csv(
            args.input,
            schema=CLICKSTREAM_SCHEMA,
            header=False,
        )

        # Parse "2019-10-01 00:00:00 UTC" -> timestamp va dan xuat event_date de phan vung
        parsed_df = (
            raw_df.withColumn(
                "event_time",
                F.to_timestamp(F.regexp_replace("event_time_raw", r" UTC$", ""), "yyyy-MM-dd HH:mm:ss"),
            )
            .withColumn("event_date", F.to_date("event_time"))
            .filter(F.col("event_date").isNotNull())
            .select(
                "event_time",
                "event_type",
                "product_id",
                "category_id",
                "category_code",
                "brand",
                "price",
                "user_id",
                "user_session",
                "event_date",
            )
        )

        spark.sql(
            f"""
            CREATE EXTERNAL TABLE IF NOT EXISTS bigdata.clickstream_events (
                event_time    TIMESTAMP,
                event_type    STRING,
                product_id    BIGINT,
                category_id   BIGINT,
                category_code STRING,
                brand         STRING,
                price         DOUBLE,
                user_id       BIGINT,
                user_session  STRING
            )
            PARTITIONED BY (event_date DATE)
            STORED AS PARQUET
            LOCATION '{HDFS_CLICKSTREAM_PARQUET}'
            """
        )

        # Repartition theo event_date giup giam so luong file nho va tranh OOM writer
        parsed_df.repartition("event_date").write.mode("overwrite").insertInto(
            "bigdata.clickstream_events",
            overwrite=True,
        )

        out_count = spark.table("bigdata.clickstream_events").count()
        duration = time.monotonic() - t0
        write_audit(
            spark,
            args.run_id,
            "phase2_ingest_to_parquet",
            "bigdata.clickstream_events",
            None,
            out_count,
            duration,
            "SUCCESS",
            f"input={args.input}, location={HDFS_CLICKSTREAM_PARQUET}",
        )
        print(
            f"[ingest_to_parquet] HOAN TAT: rows={out_count:,}, "
            f"duration={duration:.2f}s, table=bigdata.clickstream_events"
        )
    except Exception as exc:
        duration = time.monotonic() - t0
        try:
            write_audit(
                spark,
                args.run_id,
                "phase2_ingest_to_parquet",
                "bigdata.clickstream_events",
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
