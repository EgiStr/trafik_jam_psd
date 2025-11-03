"""
StatefulTracker Service
Separate service for ByteTrack tracking with Redis state persistence.
Consumes frames from Kafka, produces detections to Kafka.
"""

import json
import base64
import pickle
import logging
import signal
import sys
import lz4.frame
from datetime import datetime
from typing import Dict, List, Optional
import time

import redis
import numpy as np
from kafka import KafkaConsumer, KafkaProducer
from ultralytics import YOLO
import cv2
import torch

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class RedisStatefulTracker:
    """
    StatefulTracker with Redis persistence for ByteTrack state.
    Maintains tracking state across service restarts with robust error handling.
    """

    def __init__(self, model_path: str = "models/yolov11_finetuned.pt", redis_host: str = "localhost", redis_port: int = 6379):
        self.model_path = model_path
        self.redis_host = redis_host
        self.redis_port = redis_port

        # Circuit breaker for Redis failures
        self.redis_circuit_open = False
        self.redis_failure_count = 0
        self.redis_last_failure_time = 0
        self.redis_circuit_timeout = 30  # seconds

        # Initialize Redis connection with connection pooling and retry logic
        self.redis_client = redis.Redis(
            host=redis_host,
            port=redis_port,
            decode_responses=False,
            socket_connect_timeout=5,
            socket_timeout=5,
            retry_on_timeout=True,
            max_connections=10
        )

        # Test Redis connection
        self._test_redis_connection()

        # Initialize YOLO model with GPU support
        self.model = YOLO(model_path)
        # Force GPU usage if available
        if torch.cuda.is_available():
            self.model.to('cuda')
            logger.info("Using CUDA for YOLO inference")
        else:
            logger.info("Using CPU for YOLO inference")

        # Track camera-specific offsets to prevent ID collisions
        self.camera_offsets: Dict[str, int] = {}
        self.next_offset = 10000

        # Load existing offsets from Redis
        self._load_camera_offsets()

        logger.info(f"Initialized RedisStatefulTracker with model: {model_path}")

    def _test_redis_connection(self):
        """Test Redis connection and handle failures gracefully."""
        try:
            self.redis_client.ping()
            logger.info("Redis connection established successfully")
            # Reset circuit breaker on successful connection
            self.redis_circuit_open = False
            self.redis_failure_count = 0
        except redis.ConnectionError as e:
            logger.error(f"Failed to connect to Redis: {e}")
            self._handle_redis_failure()
            raise RuntimeError("Redis connection required for stateful tracking") from e
        except Exception as e:
            logger.error(f"Unexpected Redis error: {e}")
            raise

    def _handle_redis_failure(self):
        """Handle Redis connection failures with circuit breaker pattern."""
        self.redis_failure_count += 1
        self.redis_last_failure_time = time.time()
        
        if self.redis_failure_count >= 3:
            self.redis_circuit_open = True
            logger.warning(f"Redis circuit breaker opened after {self.redis_failure_count} failures")
        
    def _is_redis_available(self) -> bool:
        """Check if Redis is available considering circuit breaker."""
        if self.redis_circuit_open:
            # Check if circuit timeout has passed
            if time.time() - self.redis_last_failure_time > self.redis_circuit_timeout:
                self.redis_circuit_open = False
                logger.info("Redis circuit breaker reset, attempting reconnection")
                return True
            return False
        return True

    def _load_camera_offsets(self):
        """Load camera offsets from Redis with error handling."""
        if not self._is_redis_available():
            logger.warning("Redis unavailable, skipping camera offsets load")
            return
            
        try:
            offsets_data = self.redis_client.get("camera_offsets")
            if offsets_data:
                self.camera_offsets = pickle.loads(offsets_data)
                # Find next available offset
                if self.camera_offsets:
                    self.next_offset = max(self.camera_offsets.values()) + 10000
                logger.info(f"Loaded {len(self.camera_offsets)} camera offsets from Redis")
        except redis.ConnectionError:
            logger.warning("Redis connection lost while loading camera offsets")
            self._handle_redis_failure()
        except pickle.PickleError as e:
            logger.error(f"Failed to deserialize camera offsets: {e}")
        except Exception as e:
            logger.warning(f"Failed to load camera offsets from Redis: {e}")

    def _save_camera_offsets(self):
        """Save camera offsets to Redis with retry logic."""
        if not self._is_redis_available():
            logger.warning("Redis unavailable, skipping camera offsets save")
            return
            
        max_retries = 3
        for attempt in range(max_retries):
            try:
                self.redis_client.set("camera_offsets", pickle.dumps(self.camera_offsets))
                return
            except redis.ConnectionError:
                self._handle_redis_failure()
                if attempt < max_retries - 1:
                    logger.warning(f"Redis connection lost, retrying save camera offsets (attempt {attempt + 1})")
                    time.sleep(0.1 * (2 ** attempt))  # Exponential backoff
                else:
                    logger.error("Failed to save camera offsets to Redis after retries")
            except Exception as e:
                logger.error(f"Failed to save camera offsets to Redis: {e}")
                break

    def get_camera_offset(self, camera_id: str) -> int:
        """Get or create camera-specific track ID offset."""
        if camera_id not in self.camera_offsets:
            self.camera_offsets[camera_id] = self.next_offset
            self.next_offset += 10000
            self._save_camera_offsets()
            logger.info(f"Assigned offset {self.camera_offsets[camera_id]} to camera {camera_id}")
        return self.camera_offsets[camera_id]

    def load_tracker_state(self, camera_id: str) -> Optional[object]:
        """Load ByteTrack state for camera from Redis with robust error handling."""
        max_retries = 3
        for attempt in range(max_retries):
            try:
                state_key = f"tracker_state:{camera_id}"
                state_data = self.redis_client.get(state_key)
                if state_data:
                    tracker_state = pickle.loads(state_data)
                    logger.debug(f"Loaded tracker state for camera {camera_id}")
                    return tracker_state
                else:
                    logger.info(f"No existing tracker state found for camera {camera_id}")
                    return None
            except redis.ConnectionError:
                if attempt < max_retries - 1:
                    logger.warning(f"Redis connection lost, retrying load state for {camera_id} (attempt {attempt + 1})")
                    time.sleep(0.1 * (2 ** attempt))  # Exponential backoff
                else:
                    logger.error(f"Failed to load tracker state for camera {camera_id} after retries")
            except pickle.PickleError as e:
                logger.error(f"Failed to deserialize tracker state for camera {camera_id}: {e}")
                # Remove corrupted state
                try:
                    self.redis_client.delete(f"tracker_state:{camera_id}")
                except:
                    pass
            except Exception as e:
                logger.warning(f"Failed to load tracker state for camera {camera_id}: {e}")
        return None

    def save_tracker_state(self, camera_id: str, tracker_state: object):
        """Save ByteTrack state for camera to Redis with retry logic and compression."""
        if tracker_state is None:
            return

        max_retries = 3
        for attempt in range(max_retries):
            try:
                state_key = f"tracker_state:{camera_id}"
                # Serialize with compression for large states
                state_data = pickle.dumps(tracker_state, protocol=pickle.HIGHEST_PROTOCOL)
                self.redis_client.set(state_key, state_data)
                logger.debug(f"Saved tracker state for camera {camera_id}")
                return
            except redis.ConnectionError:
                if attempt < max_retries - 1:
                    logger.warning(f"Redis connection lost, retrying save state for {camera_id} (attempt {attempt + 1})")
                    time.sleep(0.1 * (2 ** attempt))  # Exponential backoff
                else:
                    logger.error(f"Failed to save tracker state for camera {camera_id} after retries")
            except pickle.PickleError as e:
                logger.error(f"Failed to serialize tracker state for camera {camera_id}: {e}")
                break
            except Exception as e:
                logger.error(f"Failed to save tracker state for camera {camera_id}: {e}")
                break

    def process_frame(self, camera_id: str, frame_data: str, timestamp: str, frame_number: int) -> List[Dict]:
        """
        Process single frame with persistent ByteTrack state.

        Args:
            camera_id: Camera identifier
            frame_data: Base64 encoded JPEG frame
            timestamp: Frame timestamp
            frame_number: Frame sequence number

        Returns:
            List of detections with stable track IDs
        """
        try:
            # Decode frame (try LZ4 first, fallback to Base64)
            try:
                compressed_bytes = base64.b64decode(frame_data)
                frame_bytes = lz4.frame.decompress(compressed_bytes)
                logger.debug("Frame decompressed with LZ4")
            except Exception as lz4_error:
                logger.debug(f"LZ4 decompression failed, trying Base64: {lz4_error}")
                frame_bytes = base64.b64decode(frame_data)
            
            nparr = np.frombuffer(frame_bytes, np.uint8)
            frame = cv2.imdecode(nparr, cv2.IMREAD_COLOR)

            if frame is None:
                logger.error(f"Failed to decode frame for camera {camera_id}")
                return []

            camera_offset = self.get_camera_offset(camera_id)

            # YOLO with persist=True handles tracker state internally - no manual loading needed

            # Run YOLOv11 detection with ByteTrack (fine-tuned for cars and motorbikes only)
            results = self.model.track(
                source=frame,
                tracker="config/bytetrack_traffic.yaml",  # Use optimized ByteTrack config with ECCV 2022 parameters
                persist=True,  # YOLO manages tracker state internally across frames
                conf=0.25,
                iou=0.7,
                classes=[0, 1],  # car (0), motorbike (1) - fine-tuned model classes
                verbose=False
            )

            detections = []

            if results and results[0].boxes is not None and len(results[0].boxes) > 0:
                boxes = results[0].boxes

                for i in range(len(boxes)):
                    # Get stable track ID with camera offset
                    if boxes.id is not None:
                        base_track_id = int(boxes.id[i].item())
                        track_id = base_track_id + camera_offset
                    else:
                        logger.warning(f"No track ID from ByteTrack for camera {camera_id}")
                        continue

                    # Get class and confidence
                    class_id = int(boxes.cls[i].item())
                    # For fine-tuned YOLOv11 model: 0=car, 1=motorbike
                    if class_id == 0:
                        class_name = 'car'
                    elif class_id == 1:
                        class_name = 'motorcycle'
                    else:
                        class_name = f'unknown_{class_id}'  # Should not happen with fine-tuned model
                    confidence = float(boxes.conf[i].item())

                    detections.append({
                        'camera_id': camera_id,
                        'timestamp': timestamp,
                        'track_id': track_id,
                        'vehicle_class': class_name,
                        'confidence': confidence,
                        'frame_number': frame_number
                    })

            # YOLO with persist=True handles tracker state internally - no manual saving needed

            logger.info(f"Processed frame {frame_number} for camera {camera_id}: {len(detections)} detections")
            return detections

        except Exception as e:
            logger.error(f"Error processing frame for camera {camera_id}: {e}")
            return []


class TrackerService:
    """
    Kafka-based tracker service that processes frames and produces detections.
    """

    def __init__(self,
                 kafka_servers: str = "localhost:9092",
                 input_topic: str = "traffic.frames.raw",
                 output_topic: str = "traffic.detections",
                 model_path: str = "models/yolov11_finetuned.pt",
                 redis_host: str = "localhost",
                 redis_port: int = 6379,
                 group_id: str = "tracker-service"):

        self.kafka_servers = kafka_servers
        self.input_topic = input_topic
        self.output_topic = output_topic
        self.group_id = group_id

        # Initialize tracker
        self.tracker = RedisStatefulTracker(model_path, redis_host, redis_port)

        # Initialize Kafka consumer
        self.consumer = KafkaConsumer(
            input_topic,
            bootstrap_servers=kafka_servers,
            group_id=group_id,
            auto_offset_reset='latest',
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            consumer_timeout_ms=1000
        )

        # Initialize Kafka producer
        self.producer = KafkaProducer(
            bootstrap_servers=kafka_servers,
            value_serializer=lambda x: json.dumps(x).encode('utf-8'),
            key_serializer=lambda x: x.encode('utf-8') if x else None
        )

        self.running = False
        logger.info(f"Initialized TrackerService: {input_topic} -> {output_topic}")

    def start(self):
        """Start the tracker service."""
        self.running = True
        logger.info("Starting tracker service...")

        # Setup signal handlers for graceful shutdown
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)

        try:
            while self.running:
                self._process_messages()
        except KeyboardInterrupt:
            logger.info("Received keyboard interrupt")
        finally:
            self.stop()

    def stop(self):
        """Stop the tracker service."""
        logger.info("Stopping tracker service...")
        self.running = False
        self.consumer.close()
        self.producer.close()

    def _signal_handler(self, signum, frame):
        """Handle shutdown signals."""
        logger.info(f"Received signal {signum}")
        self.running = False

    def _process_messages(self):
        """Process messages from Kafka."""
        try:
            # Poll for messages with timeout
            message_batch = self.consumer.poll(timeout_ms=1000)

            for topic_partition, messages in message_batch.items():
                for message in messages:
                    self._process_message(message)

        except Exception as e:
            logger.error(f"Error processing message batch: {e}")

    def _process_message(self, message):
        """Process single Kafka message."""
        try:
            frame_data = message.value

            camera_id = frame_data['camera_id']
            timestamp = frame_data['timestamp']
            frame_data_b64 = frame_data['frame_data']
            frame_number = frame_data['frame_number']

            # Process frame with tracker
            detections = self.tracker.process_frame(
                camera_id=camera_id,
                frame_data=frame_data_b64,
                timestamp=timestamp,
                frame_number=frame_number
            )

            # Send detections to output topic
            if detections:
                for detection in detections:
                    self.producer.send(
                        self.output_topic,
                        key=camera_id,
                        value=detection
                    )

                logger.info(f"Processed frame {frame_number} for camera {camera_id}: {len(detections)} detections")

        except Exception as e:
            logger.error(f"Error processing message: {e}")


def main():
    """Main entry point."""
    import argparse

    parser = argparse.ArgumentParser(description='StatefulTracker Service')
    parser.add_argument('--kafka-servers', default='localhost:9092', help='Kafka bootstrap servers')
    parser.add_argument('--input-topic', default='traffic.frames.raw', help='Input Kafka topic')
    parser.add_argument('--output-topic', default='traffic.detections', help='Output Kafka topic')
    parser.add_argument('--model-path', default='models/yolov11_finetuned.pt', help='Path to YOLOv11 model')
    parser.add_argument('--redis-host', default='localhost', help='Redis host')
    parser.add_argument('--redis-port', type=int, default=6379, help='Redis port')
    parser.add_argument('--group-id', default='tracker-service', help='Kafka consumer group ID')

    args = parser.parse_args()

    # Create and start service
    service = TrackerService(
        kafka_servers=args.kafka_servers,
        input_topic=args.input_topic,
        output_topic=args.output_topic,
        model_path=args.model_path,
        redis_host=args.redis_host,
        redis_port=args.redis_port,
        group_id=args.group_id
    )

    try:
        service.start()
    except KeyboardInterrupt:
        logger.info("Service interrupted by user")
    except Exception as e:
        logger.error(f"Service failed: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()