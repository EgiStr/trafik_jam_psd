"""
Spark Structured Streaming Job
Processes video frames with YOLOv8 detection and ByteTrack tracking.
FR-07 to FR-11
"""

import json
import base64
import numpy as np
from datetime import datetime
from typing import Iterator, Dict, List
import logging

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, window, from_json, udf, count, approx_count_distinct, sum as spark_sum, explode
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, 
    TimestampType, ArrayType, FloatType
)

# YOLOv8 and ByteTrack imports
from ultralytics import YOLO
import cv2

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class StatefulTracker:
    """
    Singleton tracker that maintains ByteTrack state across all cameras and batches.
    This is the CORRECT way to implement Kappa architecture with stateful tracking.
    """

    _instance = None
    _initialized = False

    def __new__(cls, model_path: str = "yolov8n.pt"):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __init__(self, model_path: str = "yolov8n.pt"):
        if not self._initialized:
            from ultralytics import YOLO
            import torch

            self.model_path = model_path
            self.device = 'cuda' if torch.cuda.is_available() else 'cpu'

            # Initialize model once and reuse
            self.model = YOLO(model_path)
            if self.device == 'cuda':
                self.model.to('cuda')

            # Track camera-specific offsets to prevent ID collisions
            self.camera_offsets = {}
            self.next_offset = 10000  # Start high to avoid conflicts

            self._initialized = True
            logger.info(f"Initialized singleton tracker with model: {model_path} on {self.device}")

    def get_camera_offset(self, camera_id: str) -> int:
        """Get or create camera-specific track ID offset."""
        if camera_id not in self.camera_offsets:
            self.camera_offsets[camera_id] = self.next_offset
            self.next_offset += 10000  # Space out camera offsets
            logger.info(f"Assigned offset {self.camera_offsets[camera_id]} to camera {camera_id}")
        return self.camera_offsets[camera_id]

    def process_frames(self, camera_id: str, frames_data: list) -> list:
        """
        Process frames for a camera with persistent ByteTrack state.

        Args:
            camera_id: Camera identifier
            frames_data: List of frame data sorted by frame_number

        Returns:
            List of detections with stable track IDs
        """
        if not frames_data:
            return []

        camera_offset = self.get_camera_offset(camera_id)
        all_detections = []

        logger.debug(f"Processing {len(frames_data)} frames for camera {camera_id} with offset {camera_offset}")

        # Process frames sequentially to maintain ByteTrack state
        for row in frames_data:
            frame_data = row.frame_data
            timestamp = row.timestamp
            frame_number = row.frame_number

            # Decode frame
            frame_bytes = base64.b64decode(frame_data)
            nparr = np.frombuffer(frame_bytes, np.uint8)
            frame = cv2.imdecode(nparr, cv2.IMREAD_COLOR)

            # Run YOLOv8 detection with persistent tracking
            results = self.model.track(
                frame,
                persist=True,  # CRITICAL: Maintain state across ALL frames
                tracker="/app/config/bytetrack_traffic.yaml",
                conf=0.25,
                verbose=False
            )

            # Process detections with camera-specific offset
            if results[0].boxes is not None and len(results[0].boxes) > 0:
                boxes = results[0].boxes

                for i in range(len(boxes)):
                    # Get stable track ID with camera offset
                    if boxes.id is not None:
                        base_track_id = int(boxes.id[i].item())
                        track_id = base_track_id + camera_offset
                    else:
                        # This should rarely happen with proper ByteTrack config
                        logger.warning(f"No track ID from ByteTrack for camera {camera_id}")
                        continue

                    # Get class and confidence
                    class_id = int(boxes.cls[i].item())
                    class_name = self.model.names.get(class_id, 'unknown')
                    confidence = float(boxes.conf[i].item())

                    # Normalize class name
                    if class_name == 'motorbike':
                        class_name = 'motorcycle'

                    all_detections.append({
                        'camera_id': camera_id,
                        'timestamp': str(timestamp),
                        'track_id': track_id,
                        'vehicle_class': class_name,
                        'confidence': confidence,
                        'frame_number': frame_number
                    })

        logger.info(f"Camera {camera_id}: processed {len(frames_data)} frames, generated {len(all_detections)} detections")
        return all_detections


# Global singleton instance
_tracker_instance = None

def get_tracker(model_path: str) -> StatefulTracker:
    """Get or create the global tracker instance."""
    global _tracker_instance
    if _tracker_instance is None:
        _tracker_instance = StatefulTracker(model_path)
    return _tracker_instance
# Define schemas
frame_schema = StructType([
    StructField("camera_id", StringType(), False),
    StructField("timestamp", StringType(), False),
    StructField("frame_data", StringType(), False),
    StructField("frame_number", IntegerType(), False)
])

detection_schema = StructType([
    StructField("track_id", IntegerType(), False),
    StructField("class", StringType(), False),
    StructField("confidence", FloatType(), False),
    StructField("bbox", ArrayType(FloatType()), False)
])


def create_spark_session() -> SparkSession:
    """Create and configure Spark session."""
    spark = SparkSession.builder \
        .appName("TrafficFlowAnalysis") \
        .config("spark.jars.packages", 
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
        .config("spark.sql.streaming.checkpointLocation", 
                "/tmp/spark-checkpoint") \
        .config("spark.executor.memory", "4g") \
        .config("spark.driver.memory", "2g") \
        .config("spark.sql.streaming.statefulOperator.checkCorrectness.enabled", 
                "false") \
        .config("spark.sql.execution.arrow.pyspark.enabled", "false") \
        .config("spark.python.worker.reuse", "true") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    return spark


def count_vehicles_stateful(
    spark: SparkSession,
    kafka_servers: str,
    input_topic: str,
    output_topic: str,
    model_path: str,
    window_duration: str = "10 seconds"
):
    """
    Stateful streaming job: group frames by camera and process sequentially.
    This maintains ByteTrack state across frames for stable tracking IDs.

    Args:
        spark: SparkSession
        kafka_servers: Kafka bootstrap servers
        input_topic: Input Kafka topic (frames)
        output_topic: Output Kafka topic (counts)
        model_path: Path to YOLOv8 model
        window_duration: Window duration for aggregation (FR-10)
    """

    # Read stream from Kafka (FR-07)
    df_stream = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_servers) \
        .option("subscribe", input_topic) \
        .option("startingOffsets", "latest") \
        .option("maxOffsetsPerTrigger", 1000) \
        .load()

    # Parse JSON
    df_parsed = df_stream.select(
        from_json(col("value").cast("string"), frame_schema).alias("data")
    ).select("data.*")

    # Convert timestamp string to timestamp type
    df_parsed = df_parsed.withColumn("timestamp", col("timestamp").cast("timestamp"))

    # Add watermark for late data handling
    df_watermarked = df_parsed.withWatermark("timestamp", "30 seconds")

    # Define stateful processing function
    def process_camera_frames(camera_id: str, frames_iter):
        """
        Process frames for a single camera with stateful tracking.
        Uses singleton tracker to maintain ByteTrack state across all cameras.
        """
        try:
            # Get the global singleton tracker
            tracker = get_tracker(model_path)

            # Collect all frames for this camera
            frames_data = list(frames_iter)

            if not frames_data:
                return []

            # Sort frames by frame number for sequential processing
            frames_data.sort(key=lambda x: x.frame_number)

            # Process all frames for this camera with persistent state
            detections = tracker.process_frames(camera_id, frames_data)

            return detections

        except Exception as e:
            logger.error(f"Error processing camera {camera_id}: {e}")
            return []

    # Group frames by camera and process statefully
    df_grouped = df_watermarked.groupBy("camera_id")

    # Apply stateful processing
    detection_schema = StructType([
        StructField("camera_id", StringType()),
        StructField("timestamp", StringType()),
        StructField("track_id", IntegerType()),
        StructField("vehicle_class", StringType()),
        StructField("confidence", FloatType()),
        StructField("frame_number", IntegerType())
    ])

    df_detected = df_grouped.applyInPandas(
        process_camera_frames,
        schema=detection_schema
    )

    # Count unique vehicles per window (FR-10)
    df_counts = df_detected \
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

    # Pivot to get car_count and motorcycle_count columns
    df_pivoted = df_counts.groupBy("window_start", "window_end", "camera_id") \
        .pivot("vehicle_class") \
        .sum("count") \
        .fillna(0) \
        .withColumnRenamed("car", "car_count") \
        .withColumnRenamed("motorcycle", "motorcycle_count") \
        .select(
            col("window_start"),
            col("window_end"),
            col("camera_id"),
            col("car_count"),
            col("motorcycle_count")
        )

    # Write to Kafka
    query = df_pivoted.selectExpr(
        "camera_id as key",
        """to_json(struct(
            camera_id,
            window_start as timestamp,
            car_count,
            motorcycle_count,
            window_end
        )) as value"""
    ).writeStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_servers) \
        .option("topic", output_topic) \
        .option("checkpointLocation", "/tmp/spark-checkpoint") \
        .outputMode("append") \
        .start()

    return query


def main():
    """Main entry point."""
    import argparse
    
    parser = argparse.ArgumentParser(
        description='Spark Streaming Job for Traffic Analysis'
    )
    parser.add_argument(
        '--kafka-servers',
        default='localhost:9092',
        help='Kafka bootstrap servers'
    )
    parser.add_argument(
        '--input-topic',
        default='traffic.frames.raw',
        help='Input Kafka topic'
    )
    parser.add_argument(
        '--output-topic',
        default='traffic.counts',
        help='Output Kafka topic'
    )
    parser.add_argument(
        '--model-path',
        default='models/yolov8n.pt',
        help='Path to YOLOv8 model'
    )
    parser.add_argument(
        '--window-duration',
        default='10 seconds',
        help='Aggregation window duration'
    )
    
    args = parser.parse_args()
    
    # Create Spark session
    spark = create_spark_session()
    
    logger.info("Starting Spark Streaming job...")
    
    # Start streaming job
    query = count_vehicles_stateful(
        spark=spark,
        kafka_servers=args.kafka_servers,
        input_topic=args.input_topic,
        output_topic=args.output_topic,
        model_path=args.model_path,
        window_duration=args.window_duration
    )
    
    # Wait for termination
    query.awaitTermination()


if __name__ == "__main__":
    main()