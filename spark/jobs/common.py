"""Thanh phan dung chung cho cac Spark job Phase 2 (BigLearning)."""

from __future__ import annotations

import os
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

HDFS_NAMENODE = os.getenv("HDFS_NAMENODE", "hdfs://namenode:9000")
HDFS_RAW_CLICKSTREAM = f"{HDFS_NAMENODE}/raw/clickstream/clickstream_*.log"
HDFS_WAREHOUSE_ROOT = f"{HDFS_NAMENODE}/warehouse"
HDFS_CLICKSTREAM_PARQUET = f"{HDFS_WAREHOUSE_ROOT}/clickstream_parquet"
HDFS_ORDERS_PARQUET = f"{HDFS_WAREHOUSE_ROOT}/orders_parquet"
HDFS_DAILY_SUMMARY = f"{HDFS_WAREHOUSE_ROOT}/daily_summary"

PG_HOST = os.getenv("POSTGRES_HOST", "postgres-db")
PG_PORT = os.getenv("POSTGRES_PORT", "5432")
PG_DB = os.getenv("POSTGRES_DB", "ecommerce")
PG_USER = os.getenv("POSTGRES_USER", "admin")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD", "adminpassword")
PG_JDBC_URL = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"
PG_DRIVER = "org.postgresql.Driver"

# Schema tuong minh cho log clickstream (KHONG co header)
CLICKSTREAM_SCHEMA = StructType(
    [
        StructField("event_time_raw", StringType(), nullable=False),
        StructField("event_type", StringType(), nullable=False),
        StructField("product_id", LongType(), nullable=False),
        StructField("category_id", LongType(), nullable=False),
        StructField("category_code", StringType(), nullable=True),
        StructField("brand", StringType(), nullable=True),
        StructField("price", DoubleType(), nullable=False),
        StructField("user_id", LongType(), nullable=False),
        StructField("user_session", StringType(), nullable=False),
    ]
)


def pg_properties() -> dict[str, str]:
    """Tra ve thong tin ket noi JDBC PostgreSQL."""
    return {
        "user": PG_USER,
        "password": PG_PASSWORD,
        "driver": PG_DRIVER,
    }


def make_run_id(prefix: str = "phase2") -> str:
    return f"{prefix}_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"


def build_spark(app_name: str) -> SparkSession:
    """Khoi tao SparkSession ho tro Hive 2.3.2 + HDFS + Snappy Parquet."""
    spark = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.warehouse.dir", f"{HDFS_NAMENODE}/user/hive/warehouse")
        .config("spark.hadoop.fs.defaultFS", HDFS_NAMENODE)
        .config("hive.metastore.uris", "thrift://hive-metastore:9083")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.parquet.outputTimestampType", "INT96")
        .config("spark.sql.parquet.writeLegacyFormat", "true")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.shuffle.partitions", "32")
        .config("spark.hadoop.hive.exec.dynamic.partition", "true")
        .config("spark.hadoop.hive.exec.dynamic.partition.mode", "nonstrict")
        .enableHiveSupport()
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def ensure_hive_database(spark: SparkSession) -> None:
    """Dam bao database `bigdata` da ton tai trong Hive Metastore."""
    spark.sql(
        f"CREATE DATABASE IF NOT EXISTS bigdata LOCATION '{HDFS_WAREHOUSE_ROOT}'"
    )


def write_audit(
    spark: SparkSession,
    run_id: str,
    stage: str,
    target: str,
    rows_in: int | None,
    rows_out: int | None,
    duration_sec: float,
    status: str,
    note: str,
) -> None:
    """Ghi 1 dong ket qua van hanh vao bang PostgreSQL public.pipeline_audit."""
    audit_schema = StructType(
        [
            StructField("run_id", StringType(), False),
            StructField("stage", StringType(), False),
            StructField("target", StringType(), False),
            StructField("rows_in", LongType(), True),
            StructField("rows_out", LongType(), True),
            StructField("duration_sec", DoubleType(), True),
            StructField("status", StringType(), False),
            StructField("note", StringType(), True),
        ]
    )
    df = spark.createDataFrame(
        [(run_id, stage, target, rows_in, rows_out, float(duration_sec), status, note)],
        schema=audit_schema,
    )
    df.write.jdbc(
        url=PG_JDBC_URL,
        table="public.pipeline_audit",
        mode="append",
        properties=pg_properties(),
    )
