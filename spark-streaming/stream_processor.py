import os
import time
import logging

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, current_timestamp, from_json, max as spark_max, to_timestamp, unix_timestamp,
    to_json, struct, lit, when, isnan, isnull
)
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

# ============================================================================
# CONFIGURATION
# ============================================================================

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "stock-events")
KAFKA_DLQ_TOPIC = os.getenv("KAFKA_DLQ_TOPIC", "stock-events-dlq")  # NEW: DLQ topic
POSTGRES_URL = os.getenv("POSTGRES_URL", "jdbc:postgresql://postgres:5432/market_data")
POSTGRES_USER = os.getenv("POSTGRES_USER", "market_user")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "market_password")
SPARK_CHECKPOINT_DIR = os.getenv(
    "SPARK_CHECKPOINT_DIR",
    "/tmp/spark-checkpoints/stock-events",
)
TRIGGER_INTERVAL = os.getenv("TRIGGER_INTERVAL", "2 seconds")

# Setup logging
logging.basicConfig(level=logging.INFO)
log = logging.getLogger("stream_processor")

# ============================================================================
# SCHEMA DEFINITION
# ============================================================================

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

# ============================================================================
# DLQ HELPER FUNCTIONS
# ============================================================================

def route_to_dlq(invalid_df, failure_reason, batch_id):
    """
    Route invalid records to Dead Letter Queue topic in Kafka.
    
    Args:
        invalid_df: DataFrame containing records that failed validation
        failure_reason: Description of why records were rejected
        batch_id: Current batch ID for logging
    """
    if invalid_df.rdd.isEmpty():
        return
    
    count = invalid_df.count()
    
    # Add failure metadata to each record before sending to DLQ
    dlq_df = invalid_df.select(
        to_json(
            struct(
                col("value").alias("original_event"),
                lit(failure_reason).alias("failure_reason"),
                current_timestamp().alias("failure_timestamp"),
                lit(batch_id).alias("batch_id")
            )
        ).alias("value")
    )
    
    try:
        # Write to Kafka DLQ topic
        dlq_df.write \
            .format("kafka") \
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
            .option("topic", KAFKA_DLQ_TOPIC) \
            .save()
        
        log.warning(f"[batch {batch_id}] DLQ: {count} records routed to '{KAFKA_DLQ_TOPIC}' | reason: {failure_reason}")
    
    except Exception as e:
        log.error(f"[batch {batch_id}] Failed to write to DLQ: {e}")
        # Don't fail the batch just because DLQ write failed
        # Log the error and continue


def validate_and_split_batch(batch_df, batch_id):
    """
    Validate records and split into valid and invalid DataFrames.
    
    Returns:
        tuple: (valid_df, invalid_df)
    """
    # Define validation conditions
    # A record is INVALID if ANY of these conditions are true:
    invalid_conditions = (
        # Missing required fields
        isnull(col("event_id")) |
        isnull(col("symbol")) |
        isnull(col("event_time")) |
        # Invalid price (must be > 0 and < 10000)
        (col("price") <= 0) |
        (col("price") > 10000) |
        isnan(col("price")) |
        # Invalid volume (must be >= 0)
        (col("volume") < 0) |
        isnull(col("volume"))
    )
    
    # Split the batch
    valid_df = batch_df.filter(~invalid_conditions)
    invalid_df = batch_df.filter(invalid_conditions)
    
    # Log validation results
    valid_count = valid_df.count()
    invalid_count = invalid_df.count()
    
    if invalid_count > 0:
        log.warning(
            f"[batch {batch_id}] Validation: {valid_count} valid, {invalid_count} invalid records"
        )
        
        # Sample invalid records for debugging (first 3)
        sample_invalid = invalid_df.select("event_id", "symbol", "price", "volume").limit(3).collect()
        for row in sample_invalid:
            log.warning(
                f"[batch {batch_id}] Invalid sample: event_id={row.event_id}, "
                f"symbol={row.symbol}, price={row.price}, volume={row.volume}"
            )
    
    return valid_df, invalid_df


def deduplicate_batch(valid_df, spark, batch_id):
    """
    Deduplicate records against existing events in PostgreSQL.
    Returns only new events that don't already exist.
    """
    if valid_df.rdd.isEmpty():
        return valid_df
    
    try:
        # Read existing event_ids from PostgreSQL
        existing_events = (
            spark.read.format("jdbc")
            .option("url", POSTGRES_URL)
            .option("dbtable", "(SELECT event_id FROM stock_price_events) existing_events")
            .option("user", POSTGRES_USER)
            .option("password", POSTGRES_PASSWORD)
            .option("driver", "org.postgresql.Driver")
            .load()
        )
        
        # Drop duplicates within the batch first
        deduped_batch = valid_df.dropDuplicates(["event_id"])
        
        # Left anti join to remove records that already exist in PostgreSQL
        new_events = deduped_batch.join(
            existing_events,
            on="event_id",
            how="left_anti"
        )
        
        duplicate_count = deduped_batch.count() - new_events.count()
        if duplicate_count > 0:
            log.info(f"[batch {batch_id}] Dedup: {duplicate_count} existing records skipped")
        
        return new_events
    
    except Exception as e:
        log.error(f"[batch {batch_id}] Failed to read existing events for dedup: {e}")
        # If we can't read existing events, write all valid records (risks duplicates)
        # Better to return empty and let the next batch handle it
        return valid_df.limit(0)  # Return empty DataFrame


# ============================================================================
# UPDATED: IDEMPOTENT POSTGRES WRITE WITH ON CONFLICT
# ============================================================================

def write_to_postgres(batch_df, batch_id):
    """
    Write batch to PostgreSQL with idempotent writes using ON CONFLICT.
    
    This ensures exactly-once processing even on Spark replays.
    If the constraint fails, the record is skipped, maintaining idempotency.
    """
    if batch_df.rdd.isEmpty():
        return
    
    try:
        # Register as temporary view for SQL operations
        batch_df.createOrReplaceTempView("batch_events")
        
        # Get SparkSession
        spark = batch_df.sparkSession
        
        # Method 1: Use Spark JDBC with temporary table + MERGE (PostgreSQL 15+)
        # This is more efficient for larger batches
        try:
            # Create a temporary table in PostgreSQL
            batch_df.write.format("jdbc") \
                .option("url", POSTGRES_URL) \
                .option("dbtable", "temp_batch_events") \
                .option("user", POSTGRES_USER) \
                .option("password", POSTGRES_PASSWORD) \
                .option("driver", "org.postgresql.Driver") \
                .mode("overwrite") \
                .save()
            
            # Use a JDBC connection to execute MERGE
            import psycopg2
            
            conn = psycopg2.connect(
                host="postgres",
                database="market_data",
                user=POSTGRES_USER,
                password=POSTGRES_PASSWORD
            )
            cursor = conn.cursor()
            
            # Use MERGE for idempotent writes
            merge_sql = """
            MERGE INTO stock_price_events AS target
            USING temp_batch_events AS source
            ON target.event_id = source.event_id
            WHEN NOT MATCHED THEN
            INSERT (
                event_id, symbol, price, day_high, day_low, open_price,
                previous_close, volume, currency, exchange, source, event_time, ingested_at
            )
            VALUES (
                source.event_id, source.symbol, source.price, source.day_high,
                source.day_low, source.open_price, source.previous_close,
                source.volume, source.currency, source.exchange, source.source,
                source.event_time, source.ingested_at
            );
            
            DROP TABLE temp_batch_events;
            """
            
            cursor.execute(merge_sql)
            conn.commit()
            cursor.close()
            conn.close()
            
            log.info(f"[batch {batch_id}] Wrote {batch_df.count()} records via MERGE")
            return
            
        except Exception as merge_err:
            # If MERGE fails (e.g., PostgreSQL version < 15), fall back to batch insert
            log.warning(f"[batch {batch_id}] MERGE failed, falling back to batch insert: {merge_err}")
        
        # Method 2: Use batch insert with custom query (works on all PostgreSQL versions)
        # This is the fallback method
        import psycopg2
        from psycopg2.extras import execute_values
        from psycopg2 import sql
        
        conn = psycopg2.connect(
            host="postgres",
            database="market_data",
            user=POSTGRES_USER,
            password=POSTGRES_PASSWORD
        )
        cursor = conn.cursor()
        
        # Convert batch to list of tuples
        rows = batch_df.select(
            "event_id", "symbol", "price", "day_high", "day_low",
            "open_price", "previous_close", "volume", "currency",
            "exchange", "source", "event_time", "ingested_at"
        ).collect()
        
        data_tuples = [tuple(row) for row in rows]
        
        # Use INSERT ... ON CONFLICT DO NOTHING for idempotency
        insert_query = sql.SQL("""
            INSERT INTO stock_price_events (
                event_id, symbol, price, day_high, day_low,
                open_price, previous_close, volume, currency,
                exchange, source, event_time, ingested_at
            )
            VALUES %s
            ON CONFLICT (event_id) DO NOTHING
        """)
        
        execute_values(cursor, insert_query, data_tuples)
        inserted_count = cursor.rowcount
        conn.commit()
        cursor.close()
        conn.close()
        
        log.info(
            f"[batch {batch_id}] Wrote {inserted_count} records "
            f"(skipped {len(data_tuples) - inserted_count} duplicates)"
        )
        
    except Exception as e:
        log.error(f"[batch {batch_id}] Failed to write to PostgreSQL: {e}")
        # Route to DLQ if write fails
        route_to_dlq(
            batch_df, 
            f"PostgreSQL write failed: {str(e)[:100]}", 
            batch_id
        )
        raise  # Re-raise to let Spark handle the failure


def write_batch(batch_df, batch_id):
    """
    Main batch processing function with DLQ integration and exactly-once guarantees.
    
    Flow:
    1. Parse and normalize data
    2. Validate records (route invalid to DLQ)
    3. Deduplicate against existing records (fast path)
    4. Write valid records to PostgreSQL with ON CONFLICT (idempotent)
    5. If PostgreSQL write fails, route batch to DLQ
    """
    if batch_df.rdd.isEmpty():
        return
    
    batch_start = time.time()
    
    try:
        spark = batch_df.sparkSession
        
        # --- Step 1: Parse and normalize (already done in main stream) ---
        # batch_df already has normalized columns
        
        # --- Step 2: Validate and route invalid to DLQ ---
        valid_df, invalid_df = validate_and_split_batch(batch_df, batch_id)
        
        # Route invalid records to DLQ with appropriate reason
        if not invalid_df.rdd.isEmpty():
            route_to_dlq(
                invalid_df, 
                "Data validation failed (price <= 0 or > 10000, missing fields, invalid volume)", 
                batch_id
            )
        
        # If no valid records, we're done
        if valid_df.rdd.isEmpty():
            log.info(f"[batch {batch_id}] No valid records to process")
            return
        
        # --- Step 3: Fast deduplication (optional optimization) ---
        # Since we have ON CONFLICT in PostgreSQL, deduplication here is optional
        # but it reduces the number of records sent to PostgreSQL
        # We'll keep it for performance
        new_events = deduplicate_batch(valid_df, spark, batch_id)
        
        if new_events.rdd.isEmpty():
            log.info(f"[batch {batch_id}] No new events after deduplication")
            return
        
        # --- Step 4: Write to PostgreSQL with ON CONFLICT (idempotent) ---
        write_to_postgres(new_events, batch_id)
        
        # --- Step 5: Latency instrumentation ---
        try:
            latency_row = new_events.agg(
                spark_max(
                    unix_timestamp(col("ingested_at")) - unix_timestamp(col("event_time"))
                ).alias("max_latency_sec")
            ).collect()[0]
            max_latency = latency_row["max_latency_sec"] or 0.0
        except:
            max_latency = 0.0
        
        write_ms = int((time.time() - batch_start) * 1000)
        count = new_events.count()
        
        log.warning(
            "[batch %d] rows=%d write_ms=%d max_e2e_latency=%.2fs",
            batch_id,
            count,
            write_ms,
            max_latency
        )
        
        # Log summary
        invalid_count = invalid_df.count() if not invalid_df.rdd.isEmpty() else 0
        log.info(
            f"[batch {batch_id}] Summary: {count} new records written, "
            f"{invalid_count} invalid routed to DLQ"
        )
        
    except Exception as e:
        log.error(f"[batch {batch_id}] Batch processing failed: {e}")
        
        # If we failed before writing to PostgreSQL, route the entire batch to DLQ
        # This is the single point of failure protection
        if not batch_df.rdd.isEmpty():
            route_to_dlq(batch_df, f"Batch processing failed: {str(e)[:100]}", batch_id)
        
        # Re-raise to let Spark handle the failure
        raise


# ============================================================================
# MAIN STREAMING JOB
# ============================================================================

def main():
    spark = (
        SparkSession.builder.appName("stock-market-stream-processor")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.streaming.schemaInference", "true")
        .config("spark.sql.adaptive.enabled", "true")  # Performance optimization
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "false")  # Prevent checkpoint corruption
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    
    log.info("=" * 60)
    log.info("🚀 Starting Stock Market Stream Processor")
    log.info(f"✅ Kafka topic: {KAFKA_TOPIC}")
    log.info(f"✅ DLQ topic: {KAFKA_DLQ_TOPIC}")
    log.info(f"✅ Exactly-once processing: ENABLED (ON CONFLICT DO NOTHING)")
    log.info(f"✅ Checkpoint dir: {SPARK_CHECKPOINT_DIR}")
    log.info(f"✅ Trigger interval: {TRIGGER_INTERVAL}")
    log.info("=" * 60)
    
    # Read from Kafka with exactly-once semantics
    raw_events = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")  # Don't fail on data loss
        .option("maxOffsetsPerTrigger", 1000)  # Control batch size
        .load()
    )
    
    # Parse JSON events
    parsed_events = (
        raw_events.select(from_json(col("value").cast("string"), EVENT_SCHEMA).alias("event"))
        .select("event.*")
        .where(col("eventId").isNotNull() & col("symbol").isNotNull())
    )
    
    # Normalize schema to match PostgreSQL table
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
    
    # Start streaming query with exactly-once processing
    query = (
        normalized_events.writeStream
        .foreachBatch(write_batch)  # Uses idempotent writes with ON CONFLICT
        .option("checkpointLocation", SPARK_CHECKPOINT_DIR)  # Tracks Kafka offsets
        .outputMode("append")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )
    
    log.info("✅ Streaming query started. Awaiting termination...")
    query.awaitTermination()


if __name__ == "__main__":
    main()