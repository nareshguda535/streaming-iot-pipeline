"""Streaming job — Spark Structured Streaming engine.

Reads the producer's JSON-lines files as a streaming file source (swap the
source for Kafka with ``--source kafka`` when a broker is available), applies
a watermark for late data, computes 1-minute windowed aggregations per device
type, flags anomalies, and writes to a Parquet sink with a checkpoint —
the standard exactly-once file-sink pattern.
"""
from __future__ import annotations

import argparse

import pandas as pd
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
)

SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("device_id", StringType()),
        StructField("device_type", StringType()),
        StructField("event_time", StringType()),
        StructField("temperature", DoubleType()),
        StructField("vibration", DoubleType()),
        StructField("pressure", DoubleType()),
    ]
)

ANOMALY_TEMP = 100.0
ANOMALY_VIBRATION = 9.0


def get_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("iot-streaming")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def run(events_dir: str, sink_dir: str, checkpoint: str, source: str = "file",
        topic: str = "iot-sensors", bootstrap: str = "localhost:9092") -> pd.DataFrame:
    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        if source == "kafka":
            raw = (
                spark.readStream.format("kafka")
                .option("kafka.bootstrap.servers", bootstrap)
                .option("subscribe", topic)
                .option("startingOffsets", "earliest")
                .load()
                .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e"))
                .select("e.*")
            )
        else:
            raw = (
                spark.readStream.schema(SCHEMA)
                .option("maxFilesPerTrigger", 1)  # visible micro-batches
                .json(events_dir)
            )
        events = raw.withColumn("event_ts", F.to_timestamp("event_time"))
        agg = (
            events.withWatermark("event_ts", "2 minutes")
            .groupBy(F.window("event_ts", "1 minute").alias("w"), "device_type")
            .agg(
                F.count("event_id").alias("events"),
                F.round(F.avg("temperature"), 2).alias("avg_temperature"),
                F.max("vibration").alias("max_vibration"),
                F.round(F.avg("pressure"), 2).alias("avg_pressure"),
                F.sum(
                    F.when(
                        (F.col("temperature") > ANOMALY_TEMP) | (F.col("vibration") > ANOMALY_VIBRATION),
                        1,
                    ).otherwise(0)
                ).alias("anomalies"),
            )
            .select(
                F.col("w.start").alias("window_start"), "device_type", "events",
                "avg_temperature", "max_vibration", "avg_pressure", "anomalies",
            )
        )
        query = (
            agg.writeStream.format("parquet")
            .option("path", sink_dir)
            .option("checkpointLocation", checkpoint)
            .outputMode("append")
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination()
        result = spark.read.parquet(sink_dir).orderBy("window_start", "device_type")
        return result.toPandas()
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", choices=["file", "kafka"], default="file")
    parser.add_argument("--events-dir", default="data/events")
    parser.add_argument("--sink-dir", default="data/sink")
    parser.add_argument("--checkpoint", default="data/checkpoint-spark")
    args = parser.parse_args()
    print(run(args.events_dir, args.sink_dir, args.checkpoint, source=args.source).to_string(index=False))
