import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, from_json, to_timestamp
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)


KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "stock-events")
POSTGRES_URL = os.getenv("POSTGRES_URL", "jdbc:postgresql://postgres:5432/market_data")
POSTGRES_USER = os.getenv("POSTGRES_USER", "market_user")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "market_password")
SPARK_CHECKPOINT_DIR = os.getenv(
    "SPARK_CHECKPOINT_DIR",
    "/tmp/spark-checkpoints/stock-events",
)


EVENT_SCHEMA = StructType(
    [
        StructField("eventId", StringType(), False),
        StructField("symbol", StringType(), False),
        StructField("price", DoubleType(), True),
        StructField("dayHigh", DoubleType(), True),
        StructField("dayLow", DoubleType(), True),
        StructField("open", DoubleType(), True),
        StructField("previousClose", DoubleType(), True),
        StructField("volume", LongType(), True),
        StructField("currency", StringType(), True),
        StructField("exchange", StringType(), True),
        StructField("source", StringType(), True),
        StructField("eventTime", StringType(), False),
    ]
)


def write_batch(batch_df, batch_id):
    if batch_df.rdd.isEmpty():
        return

    spark = batch_df.sparkSession
    batch_df.createOrReplaceTempView("incoming_stock_events")

    existing_events = (
        spark.read.format("jdbc")
        .option("url", POSTGRES_URL)
        .option("dbtable", "(SELECT event_id FROM stock_price_events) existing_events")
        .option("user", POSTGRES_USER)
        .option("password", POSTGRES_PASSWORD)
        .option("driver", "org.postgresql.Driver")
        .load()
    )

    events_to_write = batch_df.dropDuplicates(["event_id"]).join(
        existing_events,
        on="event_id",
        how="left_anti",
    )

    if events_to_write.rdd.isEmpty():
        return

    (
        events_to_write
        .write.format("jdbc")
        .option("url", POSTGRES_URL)
        .option("dbtable", "stock_price_events")
        .option("user", POSTGRES_USER)
        .option("password", POSTGRES_PASSWORD)
        .option("driver", "org.postgresql.Driver")
        .mode("append")
        .save()
    )


def main():
    spark = (
        SparkSession.builder.appName("stock-market-stream-processor")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw_events = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    parsed_events = (
        raw_events.select(from_json(col("value").cast("string"), EVENT_SCHEMA).alias("event"))
        .select("event.*")
        .where(col("eventId").isNotNull() & col("symbol").isNotNull())
    )

    normalized_events = parsed_events.select(
        col("eventId").alias("event_id"),
        col("symbol"),
        col("price"),
        col("dayHigh").alias("day_high"),
        col("dayLow").alias("day_low"),
        col("open").alias("open_price"),
        col("previousClose").alias("previous_close"),
        col("volume"),
        col("currency"),
        col("exchange"),
        col("source"),
        to_timestamp(col("eventTime")).alias("event_time"),
        current_timestamp().alias("ingested_at"),
    ).where(col("event_time").isNotNull())

    query = (
        normalized_events.writeStream.foreachBatch(write_batch)
        .option("checkpointLocation", SPARK_CHECKPOINT_DIR)
        .outputMode("append")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()
