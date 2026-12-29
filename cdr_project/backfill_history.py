"""Batch load of older CDRs with the same rules as the stream."""
import json

from pyspark.sql import functions as F

import config
from spark_common import CDR_SCHEMA, DEDUP_KEY, add_checks, get_spark


def main():
    spark = get_spark()
    checked = add_checks(spark.read.schema(CDR_SCHEMA).json(str(config.HISTORY))).cache()
    bad = checked.filter(F.col("reject_reason").isNotNull())
    good = checked.filter(F.col("reject_reason").isNull()).drop("reject_reason")
    clean = good.dropDuplicates(DEDUP_KEY)
    bad.write.mode("overwrite").json(str(config.DLQ / "history"))
    clean.repartition("dt").write.mode("append").partitionBy("dt").parquet(str(config.LAKE / "hot"))
    stats = {"raw": checked.count(), "invalid": bad.count(), "clean": clean.count()}
    stats["duplicates"] = stats["raw"] - stats["invalid"] - stats["clean"]
    (config.OUTPUT / "history_stats.json").write_text(json.dumps(stats, indent=2))
    print("[BACKFILL] " + " | ".join(f"{k}={v:,}" for k, v in stats.items()))
    checked.unpersist()
    return stats


if __name__ == "__main__":
    main()
