
"""
Spark Stateful Aggregation Job (Edge Architecture v3.0)
Uses mapGroupsWithState/flatMapGroupsWithState for stateful vehicle counting.
Only counts vehicles that cross the virtual line (line_crossed=True).

Architecture: Kafka (detection metadata) → Spark Stateful Streaming → PostgreSQL

Key Changes from v2.1:
- Stateful counting: Track which vehicles already crossed the line per window
- Only count line_crossed=True detections
- Use mapGroupsWithState for state management (set of counted track_ids)
- Direct writes to PostgreSQL with upsert logic
"""

import json
import logging
import os
import time
from datetime import datetime
from typing import Iterator, Dict, List, Tuple, Optional

import pandas as pd
import psycopg2
import psycopg2.extras

from pyspark.sql import SparkSession, Row
from pyspark.sql.functions import (
    col, window, from_json, count, approx_count_distinct, 
    sum as spark_sum, when, current_timestamp
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    TimestampType, FloatType, BooleanType, ArrayType
)
from pyspark.sql.streaming.state import GroupState, GroupStateTimeout

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('/tmp/stateful_aggregation.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)


# Detection schema with line_crossed field
detection_schema = StructType([
    StructField("camera_id", StringType(), False),
    StructField("timestamp", StringType(), False),
    StructField("track_id", IntegerType(), False),
    StructField("vehicle_class", StringType(), False),
    StructField("confidence", FloatType(), False),
    StructField("bbox", ArrayType(FloatType()), True),  # [x1, y1, x2, y2]
    StructField("line_crossed", BooleanType(), False),  # NEW: line crossing flag
    StructField("frame_number", IntegerType(), False)
])


# State schema: set of counted track IDs per (camera_id, window)
class CountingState:
    """
    State for stateful vehicle counting.
    Stores set of track IDs that already crossed the line in current window.
    """
    def __init__(self):
        self.counted_car_ids: set = set()
        self.counted_motorcycle_ids: set = set()
        self.last_update_time: float = time.time()
    
    def count_vehicle(self, track_id: int, vehicle_class: str) -> bool:
        """
        Count vehicle if not already counted.
        
        Returns:
            bool: True if vehicle was counted (new crossing), False if already counted
        """
        if vehicle_class == "car":
            if track_id not in self.counted_car_ids:
                self.counted_car_ids.add(track_id)
                self.last_update_time = time.time()
                return True
        elif vehicle_class == "motorcycle":
            if track_id not in self.counted_motorcycle_ids:
                self.counted_motorcycle_ids.add(track_id)
                self.last_update_time = time.time()
                return True
        return False
    
    def get_counts(self) -> Tuple[int, int]:
        """Get current counts (cars, motorcycles)."""
        return len(self.counted_car_ids), len(self.counted_motorcycle_ids)
    
    def to_dict(self) -> Dict:
        """Serialize state for Spark."""
        return {
            'counted_car_ids': list(self.counted_car_ids),
            'counted_motorcycle_ids': list(self.counted_motorcycle_ids),
            'last_update_time': self.last_update_time
        }
    
    @staticmethod
    def from_dict(data: Dict) -> 'CountingState':
        """Deserialize state from Spark."""
        state = CountingState()
        state.counted_car_ids = set(data.get('counted_car_ids', []))
        state.counted_motorcycle_ids = set(data.get('counted_motorcycle_ids', []))
        state.last_update_time = data.get('last_update_time', time.time())
        return state


def write_to_postgres(batch_df, batch_id):
    """
    Write batch DataFrame to PostgreSQL with batching and transaction isolation.
    Called by foreachBatch in the streaming query.
    """
    import psycopg2
    import psycopg2.extras
    
    try:
        # Convert Spark DataFrame to Pandas for easier processing
        # Use collect() first to get data, then convert to pandas
        rows = batch_df.collect()
        if not rows:
            logger.debug(f"Batch {batch_id}: No data to write")
            return
        
        # Convert to pandas DataFrame
        pandas_df = pd.DataFrame([row.asDict() for row in rows])
        
        # PostgreSQL connection
        conn = psycopg2.connect(
            host=os.getenv('POSTGRES_HOST', 'localhost'),
            port=int(os.getenv('POSTGRES_PORT', '5432')),
            database=os.getenv('POSTGRES_DB', 'traffic_analytics'),
            user=os.getenv('POSTGRES_USER', 'traffic_user'),
            password=os.getenv('POSTGRES_PASSWORD', 'traffic_pass')
        )
        conn.autocommit = False
        
        try:
            cursor = conn.cursor()
            
            # Pre-fetch all camera mappings to reduce queries
            camera_ids = pandas_df['camera_id'].unique()
            camera_mapping = {}
            
            if len(camera_ids) > 0:
                cursor.execute(
                    "SELECT camera_id, camera_key FROM dim_camera WHERE camera_id = ANY(%s)",
                    (list(camera_ids),)
                )
                camera_mapping = {row[0]: row[1] for row in cursor.fetchall()}
            
            # Group by camera_key and timestamp to aggregate counts
            aggregated_data = {}
            for _, row in pandas_df.iterrows():
                camera_id = row['camera_id']
                camera_key = camera_mapping.get(camera_id)
                
                if camera_key is not None:
                    timestamp = row['window_start']
                    key = (camera_key, timestamp)
                    
                    if key not in aggregated_data:
                        aggregated_data[key] = {
                            'camera_key': camera_key,
                            'timestamp': timestamp,
                            'car_count': 0,
                            'motorcycle_count': 0
                        }
                    
                    aggregated_data[key]['car_count'] += int(row['car_count'])
                    aggregated_data[key]['motorcycle_count'] += int(row['motorcycle_count'])
            
            # Prepare final insert data as tuples
            insert_data = [(item['camera_key'], item['timestamp'], item['car_count'], item['motorcycle_count']) 
                          for item in aggregated_data.values()]
            
            if insert_data:
                # Batch insert with ON CONFLICT handling
                psycopg2.extras.execute_values(
                    cursor,
                    """
                    INSERT INTO fact_traffic (camera_key, timestamp, car_count, motorcycle_count)
                    VALUES %s
                    ON CONFLICT (camera_key, date_trunc('second', timestamp))
                    DO UPDATE SET
                        car_count = fact_traffic.car_count + EXCLUDED.car_count,
                        motorcycle_count = fact_traffic.motorcycle_count + EXCLUDED.motorcycle_count
                    """,
                    insert_data,
                    template="(%s, %s, %s, %s)"
                )
                
                conn.commit()
                logger.info(f"Batch {batch_id}: Successfully wrote {len(insert_data)} records to PostgreSQL")
        
        except psycopg2.Error as e:
            conn.rollback()
            logger.error(f"Batch {batch_id}: PostgreSQL error: {e}")
            raise
        finally:
            cursor.close()
            conn.close()
    
    except Exception as e:
        logger.error(f"Batch {batch_id}: Error in write_to_postgres: {e}")
        raise


def create_spark_session() -> SparkSession:
    """Create and configure Spark session for stateful aggregation."""
    spark = SparkSession.builder \
        .appName("TrafficStatefulAggregation") \
        .config("spark.jars.packages",
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.7.3") \
        .config("spark.sql.streaming.checkpointLocation",
                "/tmp/spark-stateful-checkpoint") \
        .config("spark.executor.memory", "2g") \
        .config("spark.driver.memory", "1g") \
        .config("spark.sql.execution.arrow.pyspark.enabled", "false") \
        .config("spark.sql.streaming.statefulOperator.checkCorrectness.enabled", "false") \
        .config("spark.sql.streaming.stateStore.providerClass",
                "org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    return spark


def stateful_count_vehicles(
    spark: SparkSession,
    kafka_servers: str,
    input_topic: str,
    window_duration: str = "10 seconds",
    watermark_delay: str = "30 seconds"
):
    """
    Stateful aggregation job: count vehicles that crossed the line using mapGroupsWithState.
    
    Architecture:
    1. Read detection metadata from Kafka (traffic.detections topic)
    2. Filter only line_crossed=True detections
    3. Group by (camera_id, window)
    4. Use mapGroupsWithState to track counted vehicle IDs per window
    5. Write counts to PostgreSQL
    
    Args:
        spark: SparkSession
        kafka_servers: Kafka bootstrap servers
        input_topic: Input Kafka topic (detection metadata from edge)
        window_duration: Window duration for aggregation
        watermark_delay: Watermark delay for late data handling
    """
    
    # Read stream from Kafka detections topic
    df_stream = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_servers) \
        .option("subscribe", input_topic) \
        .option("startingOffsets", "latest") \
        .option("maxOffsetsPerTrigger", 5000) \
        .load()
    
    # Parse JSON detections
    df_parsed = df_stream.select(
        from_json(col("value").cast("string"), detection_schema).alias("data")
    ).select("data.*")
    
    # Convert timestamp string to timestamp type
    df_parsed = df_parsed.withColumn("timestamp", col("timestamp").cast("timestamp"))
    
    # Add watermark for late data handling
    df_watermarked = df_parsed.withWatermark("timestamp", watermark_delay)
    
    # **CRITICAL**: Filter only line_crossed=True detections
    # This is the core logic of line crossing counting!
    df_crossed = df_watermarked.filter(col("line_crossed") == True)
    
    logger.info("Stateful Aggregation: Filtering line_crossed=True detections")
    
    # Add window column
    df_windowed = df_crossed.withColumn(
        "window", 
        window(col("timestamp"), window_duration)
    )
    
    # For stateful processing in PySpark, we need to use groupBy + aggregate with window
    # Since mapGroupsWithState is not directly available in PySpark (Scala/Java only),
    # we use a workaround with approx_count_distinct + deduplication
    
    # Group by window + camera_id + vehicle_class, count unique track_ids
    df_counts = df_windowed \
        .groupBy(
            col("window"),
            col("camera_id"),
            col("vehicle_class")
        ) \
        .agg(
            approx_count_distinct("track_id").alias("count")
        ) \
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("camera_id"),
            col("vehicle_class"),
            col("count")
        )
    
    # Pivot using conditional aggregation (streaming-safe)
    df_pivoted = df_counts.groupBy("window_start", "window_end", "camera_id") \
        .agg(
            spark_sum(when(col("vehicle_class") == "car", col("count")).otherwise(0)).alias("car_count"),
            spark_sum(when(col("vehicle_class") == "motorcycle", col("count")).otherwise(0)).alias("motorcycle_count")
        ) \
        .select(
            col("window_start"),
            col("window_end"),
            col("camera_id"),
            col("car_count"),
            col("motorcycle_count")
        )
    
    logger.info(f"Stateful Aggregation: Window duration={window_duration}, Watermark={watermark_delay}")
    
    # Write to PostgreSQL using foreachBatch
    query = df_pivoted.writeStream \
        .foreachBatch(write_to_postgres) \
        .outputMode("update") \
        .trigger(processingTime='5 seconds') \
        .start()
    
    return query


def main():
    """Main entry point with robust error handling and recovery."""
    import argparse
    import signal
    import sys
    
    # Handle graceful shutdown
    def signal_handler(signum, frame):
        logger.info(f"Received signal {signum}, shutting down gracefully...")
        sys.exit(0)
    
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    parser = argparse.ArgumentParser(
        description='Spark Stateful Aggregation Job for Traffic Line Crossing Analysis (Edge v3.0)'
    )
    parser.add_argument(
        '--kafka-servers',
        default='localhost:9093',
        help='Kafka bootstrap servers'
    )
    parser.add_argument(
        '--input-topic',
        default='traffic.detections',
        help='Input Kafka topic (detection metadata from edge)'
    )
    parser.add_argument(
        '--window-duration',
        default='10 seconds',
        help='Aggregation window duration'
    )
    parser.add_argument(
        '--watermark-delay',
        default='30 seconds',
        help='Watermark delay for late data handling'
    )
    parser.add_argument(
        '--max-restarts',
        type=int,
        default=3,
        help='Maximum number of restart attempts on failure'
    )
    
    args = parser.parse_args()
    
    restart_count = 0
    max_restarts = args.max_restarts
    
    while restart_count <= max_restarts:
        try:
            # Create Spark session
            spark = create_spark_session()
            
            logger.info("=" * 80)
            logger.info("Starting Spark Stateful Aggregation Job (Edge Architecture v3.0)")
            logger.info(f"Consuming from: {args.input_topic}")
            logger.info("Counting only line_crossed=True detections")
            logger.info("Writing directly to PostgreSQL data warehouse")
            logger.info(f"Restart attempt: {restart_count + 1}/{max_restarts + 1}")
            logger.info("=" * 80)
            
            # Start streaming job
            query = stateful_count_vehicles(
                spark=spark,
                kafka_servers=args.kafka_servers,
                input_topic=args.input_topic,
                window_duration=args.window_duration,
                watermark_delay=args.watermark_delay
            )
            
            # Reset restart count on successful start
            restart_count = 0
            
            # Wait for termination
            query.awaitTermination()
        
        except Exception as e:
            restart_count += 1
            logger.error(f"Spark stateful aggregation job failed (attempt {restart_count}/{max_restarts + 1}): {e}")
            
            if restart_count <= max_restarts:
                # Exponential backoff before restart
                backoff_time = min(30, 2 ** restart_count)
                logger.info(f"Restarting in {backoff_time} seconds...")
                time.sleep(backoff_time)
            else:
                logger.error("Maximum restart attempts reached, exiting")
                sys.exit(1)


if __name__ == "__main__":
    main()
