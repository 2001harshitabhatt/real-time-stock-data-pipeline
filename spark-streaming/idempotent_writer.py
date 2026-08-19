# spark-streaming/idempotent_writer.py
"""
Idempotent writer for Spark Structured Streaming with exactly-once guarantees.
Uses a combination of Kafka offsets and idempotent PostgreSQL writes.
"""
import logging
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, current_timestamp
from postgres_writer import PostgreSQLWriter

logger = logging.getLogger(__name__)

class IdempotentStreamWriter:
    """
    Wrapper that ensures exactly-once processing by combining:
    1. Kafka checkpointing for offset tracking
    2. Idempotent PostgreSQL writes with ON CONFLICT DO NOTHING
    """
    
    def __init__(self, postgres_config: dict):
        """
        Args:
            postgres_config: Dict with host, database, user, password, port
        """
        self.pg_writer = PostgreSQLWriter(
            host=postgres_config.get('host', 'postgres'),
            database=postgres_config.get('database', 'stockdb'),
            user=postgres_config.get('user', 'postgres'),
            password=postgres_config.get('password', 'postgres'),
            port=postgres_config.get('port', 5432)
        )
    
    def process_batch(self, batch_df: DataFrame, batch_id: int) -> None:
        """
        Process a micro-batch with exactly-once semantics.
        
        This function is designed to be used with foreachBatch in Spark Structured Streaming.
        
        Args:
            batch_df: The micro-batch DataFrame
            batch_id: Unique batch identifier from Spark
        """
        if batch_df.count() == 0:
            logger.info(f"Batch {batch_id}: Empty batch, skipping")
            return
        
        # Add ingestion timestamp if not present
        if "ingested_at" not in batch_df.columns:
            batch_df = batch_df.withColumn("ingested_at", current_timestamp())
        
        # Validate required columns
        required_cols = ["event_id", "symbol", "price", "event_time"]
        missing_cols = [c for c in required_cols if c not in batch_df.columns]
        if missing_cols:
            logger.error(f"Batch {batch_id}: Missing required columns: {missing_cols}")
            return
        
        # Filter out records with null event_id (can't deduplicate without it)
        valid_df = batch_df.filter(col("event_id").isNotNull())
        
        if valid_df.count() == 0:
            logger.warning(f"Batch {batch_id}: All records have null event_id, skipping")
            return
        
        # Write with idempotent semantics
        inserted_count = self.pg_writer.write_batch(valid_df)
        
        logger.info(
            f"Batch {batch_id}: Processed {valid_df.count()} valid records, "
            f"inserted {inserted_count} new records"
        )
    
    def process_batch_with_validation(self, batch_df: DataFrame, batch_id: int) -> None:
        """
        Extended version with data validation before writing.
        
        Args:
            batch_df: The micro-batch DataFrame
            batch_id: Unique batch identifier from Spark
        """
        if batch_df.count() == 0:
            return
        
        # Add ingestion timestamp
        batch_df = batch_df.withColumn("ingested_at", current_timestamp())
        
        # Data quality checks
        invalid_conditions = (
            col("event_id").isNull() |
            col("symbol").isNull() |
            col("price").isNull() |
            (col("price") <= 0) |
            (col("price") > 10000)
        )
        
        valid_df = batch_df.filter(~invalid_conditions)
        invalid_df = batch_df.filter(invalid_conditions)
        
        # Log invalid records
        if invalid_df.count() > 0:
            logger.warning(
                f"Batch {batch_id}: Found {invalid_df.count()} invalid records. "
                f"Sample symbols: {invalid_df.select('symbol').limit(5).collect()}"
            )
            # Send to DLQ if configured (add DLQ handler here)
        
        # Write valid records
        if valid_df.count() > 0:
            inserted_count = self.pg_writer.write_batch(valid_df)
            logger.info(f"Batch {batch_id}: Inserted {inserted_count} records")
            