"""
RTSP Video Ingestion Service
Reads video streams from CCTV cameras and publishes frames to Kafka.
FR-01, FR-02, FR-03
"""

import cv2
import json
import time
import logging
import base64
import lz4.frame
from datetime import datetime
from typing import Optional, Dict
from kafka import KafkaProducer
from kafka.errors import KafkaError
import numpy as np

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class RTSPIngestion:
    """Handles RTSP stream ingestion and Kafka publishing."""
    
    def __init__(
        self,
        camera_id: str,
        rtsp_url: str,
        kafka_bootstrap_servers: str,
        kafka_topic: str = "traffic.frames.raw",
        target_fps: int = 15,
        jpeg_quality: int = 80,
        reconnect_delay: int = 5
    ):
        """
        Initialize RTSP Ingestion service.
        
        Args:
            camera_id: Unique identifier for the camera
            rtsp_url: RTSP stream URL
            kafka_bootstrap_servers: Kafka broker addresses
            kafka_topic: Kafka topic for publishing frames
            target_fps: Target frames per second to process
            jpeg_quality: JPEG compression quality (0-100)
            reconnect_delay: Delay in seconds before reconnecting
        """
        self.camera_id = camera_id
        self.rtsp_url = rtsp_url
        self.kafka_topic = kafka_topic
        self.target_fps = target_fps
        self.jpeg_quality = jpeg_quality
        self.reconnect_delay = reconnect_delay
        
        # Initialize Kafka producer
        self.producer = KafkaProducer(
            bootstrap_servers=kafka_bootstrap_servers,
            key_serializer=lambda k: k.encode('utf-8'),
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            acks='all',  # Wait for all replicas
            retries=3,
            max_in_flight_requests_per_connection=1  # Ensure ordering
        )
        
        self.cap: Optional[cv2.VideoCapture] = None
        self.frame_count = 0
        self.running = False
        
        logger.info(f"Initialized RTSPIngestion for camera: {camera_id}")
    
    def connect_stream(self) -> bool:
        """
        Connect to RTSP stream with error handling.
        
        Returns:
            bool: True if connection successful, False otherwise
        """
        try:
            logger.info(f"Connecting to RTSP stream: {self.rtsp_url}")
            self.cap = cv2.VideoCapture(self.rtsp_url)
            
            if not self.cap.isOpened():
                logger.error(f"Failed to open RTSP stream: {self.rtsp_url}")
                return False
            
            # Set buffer size to minimum to reduce latency
            self.cap.set(cv2.CAP_PROP_BUFFERSIZE, 1)
            
            logger.info(f"Successfully connected to camera: {self.camera_id}")
            return True
            
        except Exception as e:
            logger.error(f"Error connecting to RTSP stream: {e}")
            return False
    
    def encode_frame(self, frame: np.ndarray) -> Optional[str]:
        """
        Encode frame to JPEG and compress with LZ4 (fallback to Base64).
        
        Args:
            frame: OpenCV frame (numpy array)
            
        Returns:
            LZ4-compressed Base64 encoded JPEG string or None if encoding fails
        """
        try:
            # Encode frame to JPEG
            encode_param = [int(cv2.IMWRITE_JPEG_QUALITY), self.jpeg_quality]
            result, encoded_frame = cv2.imencode('.jpg', frame, encode_param)
            
            if not result:
                logger.error("Failed to encode frame to JPEG")
                return None
            
            # Try LZ4 compression first, fallback to Base64
            try:
                compressed_frame = lz4.frame.compress(
                    encoded_frame.tobytes(),
                    compression_level=lz4.frame.COMPRESSIONLEVEL_MINHC,
                    content_checksum=True
                )
                frame_data = base64.b64encode(compressed_frame).decode('utf-8')
                logger.debug("Frame compressed with LZ4")
            except Exception as lz4_error:
                logger.warning(f"LZ4 compression failed, falling back to Base64: {lz4_error}")
                frame_data = base64.b64encode(encoded_frame).decode('utf-8')
            
            return frame_data
            
        except Exception as e:
            logger.error(f"Error encoding frame: {e}")
            return None
    
    def publish_frame(self, frame_data: str, timestamp: str) -> bool:
        """
        Publish frame to Kafka topic.
        
        Args:
            frame_data: Base64 encoded frame
            timestamp: ISO format timestamp
            
        Returns:
            bool: True if published successfully
        """
        try:
            message = {
                "camera_id": self.camera_id,
                "timestamp": timestamp,
                "frame_data": frame_data,
                "frame_number": self.frame_count
            }
            
            # Use camera_id as key for partition ordering (FR-06)
            future = self.producer.send(
                self.kafka_topic,
                key=self.camera_id,
                value=message
            )
            
            # Wait for message to be sent (with timeout)
            record_metadata = future.get(timeout=10)
            
            logger.debug(
                f"Published frame {self.frame_count} to "
                f"topic: {record_metadata.topic}, "
                f"partition: {record_metadata.partition}, "
                f"offset: {record_metadata.offset}"
            )
            
            return True
            
        except KafkaError as e:
            logger.error(f"Kafka error publishing frame: {e}")
            return False
        except Exception as e:
            logger.error(f"Error publishing frame: {e}")
            return False
    
    def run(self):
        """
        Main ingestion loop with auto-reconnect capability.
        Implements FR-03: Parallel ingestion per camera.
        """
        self.running = True
        frame_interval = 1.0 / self.target_fps
        
        logger.info(f"Starting ingestion for camera: {self.camera_id}")
        
        while self.running:
            try:
                # Connect or reconnect to stream
                if self.cap is None or not self.cap.isOpened():
                    if not self.connect_stream():
                        logger.warning(
                            f"Reconnecting in {self.reconnect_delay} seconds..."
                        )
                        time.sleep(self.reconnect_delay)
                        continue
                
                # Read frame
                ret, frame = self.cap.read()
                
                if not ret:
                    logger.warning("Failed to read frame, attempting reconnect...")
                    self.cap.release()
                    self.cap = None
                    time.sleep(self.reconnect_delay)
                    continue
                
                # Get current timestamp
                timestamp = datetime.utcnow().isoformat()
                
                # Encode frame
                frame_encoded = self.encode_frame(frame)
                
                if frame_encoded is None:
                    continue
                
                # Publish to Kafka
                if self.publish_frame(frame_encoded, timestamp):
                    self.frame_count += 1
                    
                    if self.frame_count % 100 == 0:
                        logger.info(
                            f"Camera {self.camera_id}: "
                            f"Processed {self.frame_count} frames"
                        )
                
                # Control frame rate
                time.sleep(frame_interval)
                
            except KeyboardInterrupt:
                logger.info("Received interrupt signal, shutting down...")
                self.running = False
            except Exception as e:
                logger.error(f"Unexpected error in ingestion loop: {e}")
                time.sleep(self.reconnect_delay)
        
        self.cleanup()
    
    def cleanup(self):
        """Release resources."""
        logger.info(f"Cleaning up resources for camera: {self.camera_id}")
        
        if self.cap is not None:
            self.cap.release()
        
        if self.producer is not None:
            self.producer.flush()
            self.producer.close()
        
        logger.info("Cleanup completed")


def main():
    """Main entry point for running individual camera ingestion."""
    import argparse
    
    parser = argparse.ArgumentParser(
        description='RTSP Video Ingestion Service'
    )
    parser.add_argument(
        '--camera-id',
        required=True,
        help='Unique camera identifier'
    )
    parser.add_argument(
        '--rtsp-url',
        required=True,
        help='RTSP stream URL'
    )
    parser.add_argument(
        '--kafka-servers',
        default='localhost:9092',
        help='Kafka bootstrap servers'
    )
    parser.add_argument(
        '--kafka-topic',
        default='traffic.frames.raw',
        help='Kafka topic for frames'
    )
    parser.add_argument(
        '--fps',
        type=int,
        default=15,
        help='Target frames per second'
    )
    
    args = parser.parse_args()
    
    # Create and run ingestion service
    ingestion = RTSPIngestion(
        camera_id=args.camera_id,
        rtsp_url=args.rtsp_url,
        kafka_bootstrap_servers=args.kafka_servers,
        kafka_topic=args.kafka_topic,
        target_fps=args.fps
    )
    
    ingestion.run()


if __name__ == "__main__":
    main()
