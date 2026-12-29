"""Hourly cell-tower KPIs and subscriber billing rollups."""
from pyspark.sql import functions as F

import config
from spark_common import get_spark


def tower_kpis(df):
    answered = F.sum(F.when(F.col("duration_sec") > 0, 1).otherwise(0))
    dropped = F.sum(F.when(F.col("cause_code") == "DROPPED", 1).otherwise(0))
    return (df.groupBy(F.date_trunc("hour", "event_ts").alias("hour"), "cell_tower_id")
            .agg(F.count("*").alias("attempts"), answered.alias("answered"),
                 dropped.alias("dropped"), F.sum("duration_sec").alias("voice_seconds"),
                 F.round(F.avg("duration_sec"), 1).alias("avg_duration_sec"))
            .withColumn("asr_pct", F.round(F.col("answered") / F.col("attempts") * 100, 2))
            # drop rate is measured against answered calls
            .withColumn("cdr_pct", F.when(F.col("answered") > 0,
                        F.round(F.col("dropped") / F.col("answered") * 100, 2)))
            # Erlang = call-seconds carried in one hour / 3600
            .withColumn("erlangs", F.round(F.col("voice_seconds") / 3600, 3)))


def subscriber_billing(df):
    minutes = F.ceil(F.col("duration_sec") / 60)          # per-minute pulse
    return (df.groupBy(F.date_trunc("hour", "event_ts").alias("hour"), "calling_msisdn")
            .agg(F.count("*").alias("calls"), F.sum(minutes).alias("billed_minutes"))
            .withColumn("charge_inr", F.round(F.col("billed_minutes") * config.RATE_PER_MINUTE, 2)))


def main():
    spark = get_spark()
    paths = [str(p) for name, _, _ in config.TIERS for p in (config.LAKE / name).glob("dt=*")]
    df = spark.read.parquet(*paths)
    for name, result in [("tower_kpis", tower_kpis(df)), ("subscriber_billing", subscriber_billing(df))]:
        pdf = result.toPandas().sort_values(list(result.columns[:2]))
        pdf.to_csv(config.OUTPUT / f"{name}.csv", index=False)
        print(f"[KPI] {name}: {len(pdf):,} rows")


if __name__ == "__main__":
    main()
