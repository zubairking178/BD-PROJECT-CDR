"""Spark session, CDR schema and validation rules used by stream and batch jobs."""
import os, sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

import config

CDR_SCHEMA = StructType([
    StructField("cdr_id", StringType()),
    StructField("calling_msisdn", StringType()),
    StructField("called_msisdn", StringType()),
    StructField("call_start_utc", StringType()),
    StructField("duration_sec", IntegerType()),
    StructField("cell_tower_id", StringType()),
    StructField("cause_code", StringType()),
])
DEDUP_KEY = ["calling_msisdn", "event_ts", "cell_tower_id"]
UUID_REGEX = r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"


def get_spark(app="CDR_Pipeline", packages=None):
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    b = (SparkSession.builder.appName(app).master("local[*]")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "8")
         .config("spark.driver.memory", "2g")
         .config("spark.sql.streaming.stateStore.providerClass",
                 "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"))
    if packages:
        b = b.config("spark.jars.packages", packages)
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def add_checks(df):
    """Add event_ts, dt and reject_reason (null means the record is valid)."""
    df = df.withColumn("event_ts", F.try_to_timestamp(F.col("call_start_utc")))

    def rule(ok, name):
        return F.when(~F.coalesce(ok, F.lit(False)), F.lit(name))

    reason = F.coalesce(
        rule(F.col("cdr_id").rlike(UUID_REGEX), "bad_cdr_id"),
        rule(F.col("calling_msisdn").rlike(config.MSISDN_REGEX), "bad_calling_msisdn"),
        rule(F.col("called_msisdn").rlike(config.MSISDN_REGEX), "bad_called_msisdn"),
        rule(F.col("event_ts").isNotNull(), "bad_timestamp"),
        rule(F.col("duration_sec").between(0, 86400), "bad_duration"),
        rule(F.col("cell_tower_id").isin(config.TOWERS), "unknown_tower"),
    )
    return df.withColumn("reject_reason", reason).withColumn("dt", F.to_date("event_ts"))
