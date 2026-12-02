-- Khoi tao database catalog cho tang xu ly phan tan Spark/Hive (Phase 2)
CREATE DATABASE IF NOT EXISTS bigdata
    COMMENT 'BigLearning distributed warehouse database'
    LOCATION 'hdfs://namenode:9000/warehouse';
