# spark-streaming/postgres_writer.py
import psycopg2
from psycopg2.extras import execute_values
from psycopg2 import sql
import logging
from pyspark.sql import DataFrame
from pyspark.sql.functions import col

logger = logging.getLogger(__name__)

class PostgreSQLWriter:
    """
    Handles idempotent writes to PostgreSQL with exactly-once semantics.
    Uses INSERT ... ON CONFLICT DO NOTHING to prevent duplicates on replay.
    """
    
    def __init__(self, host: str, database: str, user: str, password: str, port: int = 5432):
        self.host = host
        self.database = database
        self.user = user
        self.password = password
        self.port = port
        self.table_name = "stock_price_events"
        
    def get_connection(self):
        """Create a PostgreSQL connection."""
        return psycopg2.connect(
            host=self.host,
            database=self.database,
            user=self.user,
            password=self.password,
            port=self.port
        )
    
    def write_batch(self, batch_df: DataFrame) -> int:
        """
        Write a batch to PostgreSQL with idempotent semantics.
        
        Args:
            batch_df: Spark DataFrame with the batch data
            
        Returns:
            Number of records successfully written
        """
        if batch_df.count() == 0:
            logger.info("Empty batch, skipping write")
            return 0
        
        # Convert Spark DataFrame to list of tuples for JDBC batch insert
        rows = batch_df.select(
            "event_id", "symbol", "price", "day_high", "day_low", 
            "open_price", "previous_close", "volume", "currency", 
            "exchange", "source", "event_time", "ingested_at"
        ).collect()
        
        # Convert to list of tuples
        data_tuples = [tuple(row) for row in rows]
        
        return self._execute_idempotent_insert(data_tuples)
    
    def _execute_idempotent_insert(self, data_tuples: list) -> int:
        """
        Execute INSERT ... ON CONFLICT DO NOTHING for exactly-once writes.
        
        This ensures that even if the same batch is replayed from Kafka,
        duplicate event_ids are skipped, maintaining exactly-once semantics.
        """
        if not data_tuples:
            return 0
        
        conn = None
        cursor = None
        inserted_count = 0
        
        try:
            conn = self.get_connection()
            cursor = conn.cursor()
            
            # Define the INSERT with ON CONFLICT DO NOTHING
            insert_query = sql.SQL("""
                INSERT INTO {table} (
                    event_id, symbol, price, day_high, day_low, 
                    open_price, previous_close, volume, currency, 
                    exchange, source, event_time, ingested_at
                )
                VALUES %s
                ON CONFLICT (event_id) DO NOTHING
            """).format(table=sql.Identifier(self.table_name))
            
            # Execute batch insert
            execute_values(cursor, insert_query, data_tuples)
            
            # Get number of inserted rows
            inserted_count = cursor.rowcount
            conn.commit()
            
            logger.info(f"Successfully inserted {inserted_count} new records (skipped {len(data_tuples) - inserted_count} duplicates)")
            
        except Exception as e:
            if conn:
                conn.rollback()
            logger.error(f"Error writing to PostgreSQL: {e}")
            raise
        
        finally:
            if cursor:
                cursor.close()
            if conn:
                conn.close()
        
        return inserted_count
    
    def write_batch_fast(self, batch_df: DataFrame) -> int:
        """
        Faster write using Spark's JDBC with custom merge query.
        Alternative approach for better performance with larger batches.
        """
        if batch_df.count() == 0:
            return 0
        
        # Register as temporary view
        batch_df.createOrReplaceTempView("batch_events")
        
        # Use Spark JDBC with a custom merge statement
        # Note: This requires Spark to have PostgreSQL JDBC driver
        merge_query = f"""
            MERGE INTO {self.table_name} AS target
            USING batch_events AS source
            ON target.event_id = source.event_id
            WHEN NOT MATCHED THEN
            INSERT (
                event_id, symbol, price, day_high, day_low, 
                open_price, previous_close, volume, currency, 
                exchange, source, event_time, ingested_at
            )
            VALUES (
                source.event_id, source.symbol, source.price, 
                source.day_high, source.day_low, source.open_price, 
                source.previous_close, source.volume, source.currency, 
                source.exchange, source.source, source.event_time, 
                source.ingested_at
            )
        """
        
        # Execute via Spark SQL
        try:
            # Use batch_df's SparkSession to execute the merge
            batch_df.sparkSession.sql(merge_query)
            logger.info(f"Fast write completed for batch")
            return batch_df.count()
        except Exception as e:
            logger.error(f"Fast write failed: {e}, falling back to batch insert")
            return self.write_batch(batch_df)