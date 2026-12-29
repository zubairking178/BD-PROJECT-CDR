"""Structured Streaming: validate, route bad rows to the DLQ, deduplicate, write Parquet."""
import argparse, json, time

from pyspark.sql import functions as F

import config
from spark_common import CDR_SCHEMA, DEDUP_KEY, add_checks, get_spark


def source_stream(spark, source, servers):
    if source == "files":                       # one file per micro-batch
        return (spark.readStream.schema(CDR_SCHEMA).option("maxFilesPerTrigger", 1)
                .json(str(config.LANDING)))
    raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", servers)
           .option("subscribe", "telecom.cdr.raw").option("startingOffsets", "earliest").load())
    return raw.select(F.from_json(F.col("value").cast("string"), CDR_SCHEMA).alias("d")).select("d.*")


def write_hot(batch, batch_id):
    # Plain Parquet writes, not the streaming file sink: the sink keeps its own file log, which
    # would hide backfilled files and break once the lifecycle job moves partitions away.
    batch.write.mode("append").partitionBy("dt").parquet(str(config.LAKE / "hot"))


def main(source="files", servers="localhost:9092"):
    packages = None
    if source == "kafka":
        import pyspark
        packages = f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}"
    spark = get_spark("CDR_Ingestion_Deduplication", packages)
    started = time.time()
    checked = add_checks(source_stream(spark, source, servers))

    rejects = (checked.filter(F.col("reject_reason").isNotNull())
               .writeStream.format("json").option("path", str(config.DLQ / "stream"))
               .option("checkpointLocation", str(config.CHECKPOINT / "dlq"))
               .trigger(availableNow=True).start())

    clean = (checked.filter(F.col("reject_reason").isNull()).drop("reject_reason")
             .withWatermark("event_ts", "24 hours")
             .dropDuplicates(DEDUP_KEY)
             .writeStream.foreachBatch(write_hot)
             .option("checkpointLocation", str(config.CHECKPOINT / "dedup"))
             .trigger(availableNow=True).start())

    rejects.awaitTermination()
    clean.awaitTermination()
    seconds = time.time() - started

    progress = [json.loads(p.json) for p in clean.recentProgress]
    stats = {
        "raw": sum(p["numInputRows"] for p in progress),
        "too_late": sum(o["numRowsDroppedByWatermark"] for p in progress for o in p["stateOperators"]),
        "clean": spark.read.parquet(str(config.LAKE / "hot")).count(),
        "invalid": spark.read.json(str(config.DLQ / "stream")).count(),
        "seconds": round(seconds, 1),
    }
    stats["duplicates"] = stats["raw"] - stats["invalid"] - stats["too_late"] - stats["clean"]
    stats["records_per_sec"] = round(stats["raw"] / seconds)
    config.OUTPUT.mkdir(exist_ok=True)
    (config.OUTPUT / "stream_stats.json").write_text(json.dumps(stats, indent=2))
    print("[STREAM] " + " | ".join(f"{k}={v:,}" for k, v in stats.items()))
    return stats


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--source", choices=["files", "kafka"], default="files")
    p.add_argument("--servers", default="localhost:9092")
    a = p.parse_args()
    main(a.source, a.servers)
