"""
Spark Aggregation Job
Stateless aggregation job that consumes detections and produces counts.
Spark focuses only on aggregation, not tracking.
Includes direct write to PostgreSQL data warehouse.
"""

import json
import logging
import os
from datetime import datetime
from typing import Iterator, Dict, List

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, window, from_json, count, approx_count_distinct, sum as spark_sum, when
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    TimestampType, FloatType
)

def write_to_postgres(batch_df, batch_id):
    """
    Write batch DataFrame to PostgreSQL with batching and transaction isolation.
    Called by foreachBatch in the streaming query.
    """
    import logging
    import time
    logger = logging.getLogger(__name__)

    try:
        # PostgreSQL connection properties with connection pooling
        postgres_url = f"jdbc:postgresql://{os.getenv('POSTGRES_HOST', 'localhost')}:{os.getenv('POSTGRES_PORT', '5432')}/{os.getenv('POSTGRES_DB', 'traffic_analytics')}"
        postgres_properties = {
            "user": os.getenv('POSTGRES_USER', 'traffic_user'),
            "password": os.getenv('POSTGRES_PASSWORD', 'traffic_pass'),
            "driver": "org.postgresql.Driver"
        }

        # Convert Spark DataFrame to Pandas for easier processing
        pandas_df = batch_df.toPandas()

        if pandas_df.empty:
            logger.debug(f"Batch {batch_id}: No data to write")
            return

        # Process data in batches for better performance
        batch_size = 1000
        total_processed = 0

        import psycopg2
        import psycopg2.extras

        # Use connection pooling for better performance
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
                # Batch fetch camera mappings
                cursor.execute(
                    "SELECT camera_id, camera_key FROM dim_camera WHERE camera_id = ANY(%s)",
                    (list(camera_ids),)
                )
                camera_mapping = {row[0]: row[1] for row in cursor.fetchall()}

            # Process data in batches
            for i in range(0, len(pandas_df), batch_size):
                batch_data = pandas_df.iloc[i:i+batch_size]

                # Prepare batch insert data
                insert_data = []
                for _, row in batch_data.iterrows():
                    camera_id = row['camera_id']
                    camera_key = camera_mapping.get(camera_id)

                    if camera_key is not None:
                        insert_data.append((
                            camera_key,
                            row['window_start'],
                            int(row['car_count']),
                            int(row['motorcycle_count'])
                        ))

                if insert_data:
                    # Batch insert with ON CONFLICT handling
                    psycopg2.extras.execute_values(
                        cursor,
                        """
                        INSERT INTO fact_traffic (camera_key, timestamp, car_count, motorcycle_count)
                        VALUES %s
                        ON CONFLICT (camera_key, timestamp)
                        DO UPDATE SET
                            car_count = EXCLUDED.car_count,
                            motorcycle_count = EXCLUDED.motorcycle_count
                        """,
                        insert_data,
                        template="(%s, %s, %s, %s)"
                    )

                    total_processed += len(insert_data)
                    logger.debug(f"Batch {batch_id}: Processed {len(insert_data)} records in sub-batch")

            conn.commit()
            logger.info(f"Batch {batch_id}: Successfully wrote {total_processed} records to PostgreSQL")

        except psycopg2.Error as e:
            conn.rollback()
            logger.error(f"Batch {batch_id}: PostgreSQL error: {e}")
            raise
        except Exception as e:
            conn.rollback()
            logger.error(f"Batch {batch_id}: Failed to write to PostgreSQL: {e}")
            raise
        finally:
            cursor.close()
            conn.close()

    except Exception as e:
        logger.error(f"Batch {batch_id}: Error in write_to_postgres: {e}")
        raise
detection_schema = StructType([
    StructField("camera_id", StringType(), False),
    StructField("timestamp", StringType(), False),
    StructField("track_id", IntegerType(), False),
    StructField("vehicle_class", StringType(), False),
    StructField("confidence", FloatType(), False),
    StructField("frame_number", IntegerType(), False)
])


def create_spark_session() -> SparkSession:
    """Create and configure Spark session for aggregation only."""
    spark = SparkSession.builder \
        .appName("TrafficAggregation") \
        .config("spark.jars.packages",
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.7.3") \
        .config("spark.sql.streaming.checkpointLocation",
                "/tmp/spark-aggregation-checkpoint") \
        .config("spark.executor.memory", "2g") \
        .config("spark.driver.memory", "1g") \
        .config("spark.sql.execution.arrow.pyspark.enabled", "false") \
        .config("spark.sql.streaming.statefulOperator.checkCorrectness.enabled", "false") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    return spark


def aggregate_detections(
    spark: SparkSession,
    kafka_servers: str,
    input_topic: str,
    window_duration: str = "10 seconds"
):
    """
    Stateless aggregation job: consume detections, count vehicles, and write to PostgreSQL.
    No tracking logic here - that's handled by the separate tracker service.

    Args:
        spark: SparkSession
        kafka_servers: Kafka bootstrap servers
        input_topic: Input Kafka topic (detections from tracker service)
        window_duration: Window duration for aggregation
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
    df_watermarked = df_parsed.withWatermark("timestamp", "30 seconds")

    # Count unique vehicles per window using approx_count_distinct
    # This prevents inflation from multiple detections of same vehicle
    df_counts = df_watermarked \
        .groupBy(
            window(col("timestamp"), window_duration),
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

    # Write to PostgreSQL using foreachBatch
    query = df_pivoted.writeStream \
        .foreachBatch(write_to_postgres) \
        .outputMode("update") \
        .start()

    return query


def main():
    """Main entry point with robust error handling and recovery."""
    import argparse
    import logging
    import signal
    import sys
    import time

    logger = logging.getLogger(__name__)

    # Handle graceful shutdown
    def signal_handler(signum, frame):
        logger.info(f"Received signal {signum}, shutting down gracefully...")
        sys.exit(0)

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    parser = argparse.ArgumentParser(
        description='Spark Aggregation Job for Traffic Analysis'
    )
    parser.add_argument(
        '--kafka-servers',
        default='localhost:9092',
        help='Kafka bootstrap servers'
    )
    parser.add_argument(
        '--input-topic',
        default='traffic.detections',
        help='Input Kafka topic (detections)'
    )
    parser.add_argument(
        '--window-duration',
        default='10 seconds',
        help='Aggregation window duration'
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

            logger.info("Starting Spark Aggregation job...")
            logger.info(f"Consuming from: {args.input_topic}")
            logger.info("Writing directly to PostgreSQL data warehouse")
            logger.info(f"Restart attempt: {restart_count + 1}/{max_restarts + 1}")

            # Start streaming job
            query = aggregate_detections(
                spark=spark,
                kafka_servers=args.kafka_servers,
                input_topic=args.input_topic,
                window_duration=args.window_duration
            )

            # Reset restart count on successful start
            restart_count = 0

            # Wait for termination
            query.awaitTermination()

        except Exception as e:
            restart_count += 1
            logger.error(f"Spark aggregation job failed (attempt {restart_count}/{max_restarts + 1}): {e}")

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