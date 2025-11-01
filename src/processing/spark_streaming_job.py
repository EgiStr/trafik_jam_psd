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


class VehicleDetectorTracker:
    """
    Wrapper for YOLOv8 detection and ByteTrack tracking.
    Designed to be serializable for Spark with GPU support.
    """
    
    def __init__(self, model_path: str = "yolov8n.pt", use_gpu: bool = True):
        """Initialize detector and tracker with GPU support."""
        import torch
        
        self.model = YOLO(model_path)
        self.trackers = {}  # Dictionary to store trackers per camera
        
        # Auto-detect and use GPU if available
        self.device = 'cuda' if use_gpu and torch.cuda.is_available() else 'cpu'
        if self.device == 'cuda':
            self.model.to('cuda')
            gpu_name = torch.cuda.get_device_name(0)
            logger.info(f"Using GPU: {gpu_name}")
        else:
            logger.info("Using CPU for inference")
        
        # Vehicle classes from fine-tuned model (uin.pt)
        # Get class names directly from model
        self.vehicle_classes = self.model.names  # {0: 'car', 1: 'motorbike'}
        logger.info(f"Model classes: {self.vehicle_classes}")
        
        logger.info(f"Initialized YOLOv8 model: {model_path} on {self.device}")
    
    def process_frame(
        self, 
        camera_id: str, 
        frame_data: str
    ) -> List[Dict]:
        """
        Process a single frame: detect and track vehicles.
        
        Args:
            camera_id: Camera identifier
            frame_data: Base64 encoded frame
            
        Returns:
            List of detected vehicles with tracking IDs
        """
        try:
            # Decode frame
            frame_bytes = base64.b64decode(frame_data)
            nparr = np.frombuffer(frame_bytes, np.uint8)
            frame = cv2.imdecode(nparr, cv2.IMREAD_COLOR)
            
            # Run YOLOv8 detection with tracking (FR-08, FR-09)
            results = self.model.track(
                frame,
                persist=True,  # Enable tracking across frames
                tracker="bytetrack.yaml",  # Use ByteTrack
                conf=0.20,  # Lower confidence threshold for better detection
                verbose=False
            )
            
            detections = []
            
            if results[0].boxes is not None and len(results[0].boxes) > 0:
                boxes = results[0].boxes
                
                for i in range(len(boxes)):
                    # Get tracking ID (use hash if tracking not initialized)
                    if boxes.id is not None:
                        track_id = int(boxes.id[i].item())
                    else:
                        # Generate temporary ID from bbox for first detections
                        bbox_temp = boxes.xyxy[i].cpu().numpy()
                        track_id = hash(tuple(bbox_temp)) % 100000
                    
                    # Get class
                    class_id = int(boxes.cls[i].item())
                    class_name = self.vehicle_classes.get(class_id, 'unknown')
                    
                    # Normalize class name for consistency
                    if class_name == 'motorbike':
                        class_name = 'motorcycle'
                    
                    # Get confidence
                    confidence = float(boxes.conf[i].item())
                    
                    # Get bounding box
                    bbox = boxes.xyxy[i].cpu().numpy().tolist()
                    
                    detections.append({
                        'track_id': track_id,
                        'class': class_name,
                        'confidence': confidence,
                        'bbox': bbox
                    })
            
            return detections
            
        except Exception as e:
            logger.error(f"Error processing frame: {e}")
            return []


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


def count_vehicles(
    spark: SparkSession,
    kafka_servers: str,
    input_topic: str,
    output_topic: str,
    model_path: str,
    window_duration: str = "10 seconds"
):
    """
    Main streaming job: read frames, detect, track, and count vehicles.
    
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
        .option("maxOffsetsPerTrigger", 100) \
        .load()
    
    # Parse JSON
    df_parsed = df_stream.select(
        from_json(col("value").cast("string"), frame_schema).alias("data")
    ).select("data.*")
    
    # Convert timestamp string to timestamp type
    df_parsed = df_parsed.withColumn("timestamp", col("timestamp").cast("timestamp"))
    
    # Add watermark for late data handling
    df_watermarked = df_parsed.withWatermark("timestamp", "30 seconds")
    
    # Define detection UDF that returns array of detections
    def detect_vehicles_python(camera_id: str, frame_data: str, timestamp: str):
        """Process frame with YOLOv8 - returns list of detections"""
        global _detector_instance
        
        try:
            # Initialize detector once per executor (singleton pattern)
            if '_detector_instance' not in globals():
                _detector_instance = VehicleDetectorTracker(model_path, use_gpu=True)
            
            detections = _detector_instance.process_frame(camera_id, frame_data)
            
            # Convert to list of rows
            result = []
            for det in detections:
                result.append({
                    'camera_id': camera_id,
                    'timestamp': timestamp,
                    'track_id': det['track_id'],
                    'vehicle_class': det['class'],
                    'confidence': det['confidence']
                })
            return result
        except Exception as e:
            logger.error(f"Detection error for {camera_id}: {str(e)}")
            return []
    
    # Register UDF that returns array of structs
    detection_struct = StructType([
        StructField("camera_id", StringType()),
        StructField("timestamp", StringType()),
        StructField("track_id", IntegerType()),
        StructField("vehicle_class", StringType()),
        StructField("confidence", FloatType())
    ])
    
    detect_udf = udf(detect_vehicles_python, ArrayType(detection_struct))
    
    # Apply detection and explode results
    df_detected = df_watermarked \
        .withColumn("detections", detect_udf(
            col("camera_id"),
            col("frame_data"),
            col("timestamp").cast("string")
        )) \
        .select(explode(col("detections")).alias("detection")) \
        .select(
            col("detection.camera_id").alias("camera_id"),
            col("detection.timestamp").cast("timestamp").alias("timestamp"),
            col("detection.track_id").alias("track_id"),
            col("detection.vehicle_class").alias("vehicle_class"),
            col("detection.confidence").alias("confidence")
        )
    
    # Count unique vehicles per window (FR-10)
    # Group by window, camera, and vehicle class
    # Use approx_count_distinct for streaming (exact distinct not supported)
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
        .pivot("vehicle_class", ["car", "motorcycle"]) \
        .sum("count") \
        .fillna(0)
    
    # Prepare output with proper column names
    df_output = df_pivoted.select(
        col("camera_id"),
        col("window_end").alias("timestamp"),
        col("car").cast("long").alias("car_count"),
        col("motorcycle").cast("long").alias("motorcycle_count")
    )
    
    # Convert to JSON and write to Kafka (FR-11)
    query = df_output \
        .selectExpr(
            "camera_id as key",
            """to_json(
                struct(
                    camera_id, 
                    timestamp, 
                    car_count, 
                    motorcycle_count
                )
            ) as value"""
        ) \
        .writeStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_servers) \
        .option("topic", output_topic) \
        .option("checkpointLocation", "/tmp/spark-checkpoint/counts") \
        .outputMode("update") \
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
    query = count_vehicles(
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
