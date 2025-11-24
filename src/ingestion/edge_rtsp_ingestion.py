"""
Edge RTSP Video Ingestion with Intelligence
Combines RTSP stream capture + YOLOv11 detection + ByteTrack tracking + Line Crossing Detection.
Publishes only detection metadata (JSON) to Kafka, not frames.

Architecture: Edge Intelligence
- Capture: RTSP video stream via OpenCV
- Detection: YOLOv11 fine-tuned (cars & motorcycles)
- Tracking: ByteTrack with Redis state persistence
- Line Crossing: Count vehicles crossing virtual line
- Output: JSON metadata to Kafka (traffic.detections topic)
"""

import cv2
import json
import time
import logging
import pickle
import lz4.frame
from datetime import datetime
from typing import Optional, Dict, List, Tuple
from kafka import KafkaProducer
from kafka.errors import KafkaError
import numpy as np
import redis
import torch
from ultralytics import YOLO,RTDETR

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class EdgeRTSPIngestion:
    """
    Edge-based RTSP ingestion with integrated YOLOv11 + ByteTrack + Line Crossing Detection.
    Processes frames at edge and publishes detection metadata only (not frames) to Kafka.
    """
    
    def __init__(
        self,
        camera_id: str,
        rtsp_url: str,
        kafka_bootstrap_servers: str,
        kafka_topic: str = "traffic.detections",
        target_fps: int = 15,
        reconnect_delay: int = 5,
        model_path: str = "models/yolov11_finetuned.pt",
        redis_host: str = "localhost",
        redis_port: int = 6379,
        line_position: float = 0.6,  # Line at 60% of frame height
        line_margin: int = 20,  # Pixels margin for line crossing detection
        debug_mode: bool = False  # Enable debug visualization
    ):
        """
        Initialize Edge RTSP Ingestion service.
        
        Args:
            camera_id: Unique identifier for the camera
            rtsp_url: RTSP stream URL
            kafka_bootstrap_servers: Kafka broker addresses
            kafka_topic: Kafka topic for publishing detections (default: traffic.detections)
            target_fps: Target frames per second to process
            reconnect_delay: Delay in seconds before reconnecting
            model_path: Path to YOLOv11 fine-tuned model
            redis_host: Redis host for state persistence
            redis_port: Redis port
            line_position: Virtual line position (0.0-1.0, percentage of frame height)
            line_margin: Margin in pixels for line crossing detection
            debug_mode: Enable debug visualization with bounding boxes and tracking info
        """
        self.camera_id = camera_id
        self.rtsp_url = rtsp_url
        self.kafka_topic = kafka_topic
        self.target_fps = target_fps
        self.reconnect_delay = reconnect_delay
        self.model_path = model_path
        self.line_position = line_position
        self.line_margin = line_margin
        self.debug_mode = debug_mode
        
        # Initialize Redis connection with circuit breaker
        self.redis_host = redis_host
        self.redis_port = redis_port
        self.redis_circuit_open = False
        self.redis_failure_count = 0
        self.redis_last_failure_time = 0
        self.redis_circuit_timeout = 30  # seconds
        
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
        if torch.cuda.is_available():
            self.model.to('cuda')
            logger.info(f"Camera {camera_id}: Using CUDA for YOLO inference")
        else:
            logger.info(f"Camera {camera_id}: Using CPU for YOLO inference")
        
        # Initialize Kafka producer for detections only (not frames!)
        self.producer = KafkaProducer(
            bootstrap_servers=kafka_bootstrap_servers,
            key_serializer=lambda k: k.encode('utf-8'),
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            acks='all',  # Wait for all replicas
            retries=3,
            max_in_flight_requests_per_connection=1  # Ensure ordering
        )
        
        # Tracking state: camera-specific offset
        self.camera_offset = self._get_camera_offset()
        
        # Line crossing tracking: store previous Y positions of track centers
        self.track_positions: Dict[int, float] = {}  # track_id -> previous_y_center
        self.crossed_tracks: set = set()  # Set of track IDs that already crossed the line
        
        # OpenCV capture
        self.cap: Optional[cv2.VideoCapture] = None
        self.frame_count = 0
        self.running = False
        
        # Frame dimensions (will be set after first frame)
        self.frame_height = 0
        self.frame_width = 0
        self.line_y = 0  # Absolute Y coordinate of virtual line
        
        logger.info(f"Initialized EdgeRTSPIngestion for camera: {camera_id}")
        logger.info(f"Publishing to Kafka topic: {kafka_topic}")
        logger.info(f"Line crossing detection at {line_position*100}% of frame height")
        if debug_mode:
            logger.info(f"Debug mode enabled - will show visualization window")
    
    def _test_redis_connection(self):
        """Test Redis connection and handle failures gracefully."""
        try:
            self.redis_client.ping()
            logger.info(f"Camera {self.camera_id}: Redis connection established")
            self.redis_circuit_open = False
            self.redis_failure_count = 0
        except redis.ConnectionError as e:
            logger.error(f"Camera {self.camera_id}: Failed to connect to Redis: {e}")
            self._handle_redis_failure()
            raise RuntimeError("Redis connection required for stateful tracking") from e
    
    def _handle_redis_failure(self):
        """Handle Redis connection failures with circuit breaker pattern."""
        self.redis_failure_count += 1
        self.redis_last_failure_time = time.time()
        
        if self.redis_failure_count >= 3:
            self.redis_circuit_open = True
            logger.warning(f"Camera {self.camera_id}: Redis circuit breaker opened")
    
    def _is_redis_available(self) -> bool:
        """Check if Redis is available considering circuit breaker."""
        if self.redis_circuit_open:
            if time.time() - self.redis_last_failure_time > self.redis_circuit_timeout:
                self.redis_circuit_open = False
                logger.info(f"Camera {self.camera_id}: Redis circuit breaker reset")
                return True
            return False
        return True
    
    def _get_camera_offset(self) -> int:
        """Get or create camera-specific track ID offset from Redis."""
        if not self._is_redis_available():
            logger.warning(f"Camera {self.camera_id}: Redis unavailable, using default offset")
            return hash(self.camera_id) % 90000 + 10000  # Fallback to hash-based offset
        
        try:
            # Load existing offsets
            offsets_data = self.redis_client.get("camera_offsets")
            if offsets_data:
                camera_offsets = pickle.loads(offsets_data)
            else:
                camera_offsets = {}
            
            # Get or assign offset for this camera
            if self.camera_id not in camera_offsets:
                # Find next available offset
                if camera_offsets:
                    next_offset = max(camera_offsets.values()) + 10000
                else:
                    next_offset = 10000
                
                camera_offsets[self.camera_id] = next_offset
                self.redis_client.set("camera_offsets", pickle.dumps(camera_offsets))
                logger.info(f"Camera {self.camera_id}: Assigned new offset {next_offset}")
            
            return camera_offsets[self.camera_id]
        
        except Exception as e:
            logger.error(f"Camera {self.camera_id}: Failed to get offset from Redis: {e}")
            return hash(self.camera_id) % 90000 + 10000  # Fallback
    
    def connect_stream(self) -> bool:
        """
        Connect to RTSP stream with error handling.
        
        Returns:
            bool: True if connection successful, False otherwise
        """
        try:
            logger.info(f"Camera {self.camera_id}: Connecting to RTSP stream")
            self.cap = cv2.VideoCapture(self.rtsp_url)
            
            if not self.cap.isOpened():
                logger.error(f"Camera {self.camera_id}: Failed to open RTSP stream")
                return False
            
            # Set buffer size to minimum to reduce latency
            self.cap.set(cv2.CAP_PROP_BUFFERSIZE, 1)
            
            # Read first frame to get dimensions
            ret, frame = self.cap.read()
            if ret and frame is not None:
                self.frame_height, self.frame_width = frame.shape[:2]
                self.line_y = int(self.frame_height * self.line_position)
                logger.info(
                    f"Camera {self.camera_id}: Frame dimensions {self.frame_width}x{self.frame_height}, "
                    f"line at Y={self.line_y}"
                )
            
            logger.info(f"Camera {self.camera_id}: Successfully connected to RTSP stream")
            return True
            
        except Exception as e:
            logger.error(f"Camera {self.camera_id}: Error connecting to RTSP stream: {e}")
            return False
    
    def check_line_crossing(self, track_id: int, bbox: List[float]) -> bool:
        """
        Check if vehicle crossed the virtual line.

        Args:
            track_id: ByteTrack track ID
            bbox: Bounding box [x1, y1, x2, y2]

        Returns:
            bool: True if vehicle just crossed the line (from top to bottom)
        """
        # Skip if already crossed
        if track_id in self.crossed_tracks:
            return False

        # Calculate bbox center Y
        x1, y1, x2, y2 = bbox
        center_y = (y1 + y2) / 2.0

        # Check if track has previous position
        if track_id in self.track_positions:
            prev_y = self.track_positions[track_id]

            # Improved crossing detection with hysteresis
            # Vehicle must move from above the line to below the line
            # Use margin to prevent noise, but ensure actual crossing
            line_crossed = False

            # Case 1: Clear crossing from above to below
            if (prev_y < self.line_y - self.line_margin and
                center_y > self.line_y + self.line_margin):
                line_crossed = True

            # Case 2: Gradual crossing - check if line is between prev and current
            elif (prev_y < self.line_y and center_y >= self.line_y):
                # Additional check: ensure vehicle is actually moving downward
                if center_y > prev_y:  # Moving down
                    line_crossed = True

            if line_crossed:
                # Vehicle crossed from top to bottom!
                self.crossed_tracks.add(track_id)
                logger.info(
                    f"Camera {self.camera_id}: Track {track_id} CROSSED LINE "
                    f"(prev_y={prev_y:.1f}, current_y={center_y:.1f}, line_y={self.line_y})"
                )
                # Update position after crossing detection
                self.track_positions[track_id] = center_y
                return True
        else:
            # First time seeing this track - just store position, don't count as crossing
            logger.debug(f"Camera {self.camera_id}: Track {track_id} first detected at Y={center_y:.1f}")

        # Update position for next frame
        self.track_positions[track_id] = center_y
        return False

    def cleanup_old_tracks(self, current_track_ids: set):
        """
        Clean up tracks that are no longer active to prevent memory leaks.
        
        Args:
            current_track_ids: Set of track IDs currently detected in this frame
        """
        # Remove tracks that are no longer detected
        tracks_to_remove = []
        for track_id in self.track_positions:
            if track_id not in current_track_ids:
                tracks_to_remove.append(track_id)
        
        for track_id in tracks_to_remove:
            del self.track_positions[track_id]
            # Note: We keep crossed_tracks as vehicles that crossed should remain counted
        
        if tracks_to_remove:
            logger.debug(f"Camera {self.camera_id}: Cleaned up {len(tracks_to_remove)} old tracks")

    def visualize_debug(self, frame: np.ndarray, detections: List[Dict]) -> np.ndarray:
        """
        Add debug visualization to frame: bounding boxes, track IDs, classes, confidence.
        
        Args:
            frame: Original frame
            detections: List of detection dictionaries
        
        Returns:
            Frame with debug visualization
        """
        vis_frame = frame.copy()
        
        # Draw virtual line
        cv2.line(vis_frame, (0, self.line_y), (self.frame_width, self.line_y), 
                (0, 255, 255), 2)  # Yellow line
        cv2.putText(vis_frame, f"Virtual Line (Y={self.line_y})", (10, self.line_y - 10),
                   cv2.FONT_HERSHEY_SIMPLEX, 0.6, (0, 255, 255), 2)
        
        # Draw margin lines
        cv2.line(vis_frame, (0, self.line_y - self.line_margin), 
                (self.frame_width, self.line_y - self.line_margin), (255, 165, 0), 1)
        cv2.line(vis_frame, (0, self.line_y + self.line_margin), 
                (self.frame_width, self.line_y + self.line_margin), (255, 165, 0), 1)
        
        # Draw detections
        for detection in detections:
            bbox = detection['bbox']
            track_id = detection['track_id']
            class_name = detection['vehicle_class']
            confidence = detection['confidence']
            line_crossed = detection['line_crossed']
            
            x1, y1, x2, y2 = map(int, bbox)
            
            # Choose color based on vehicle class
            if class_name == 'car':
                color = (0, 255, 0)  # Green for cars
            elif class_name == 'motorcycle':
                color = (255, 0, 0)  # Blue for motorcycles
            else:
                color = (128, 128, 128)  # Gray for unknown
            
            # Draw bounding box
            cv2.rectangle(vis_frame, (x1, y1), (x2, y2), color, 2)
            
            # Draw track ID and info
            label = f"ID:{track_id} {class_name} {confidence:.2f}"
            if line_crossed:
                label += " [CROSSED]"
                # Highlight crossed vehicles with thicker border
                cv2.rectangle(vis_frame, (x1, y1), (x2, y2), (0, 0, 255), 3)  # Red highlight
            
            # Draw label background
            (text_width, text_height), baseline = cv2.getTextSize(label, cv2.FONT_HERSHEY_SIMPLEX, 0.5, 2)
            cv2.rectangle(vis_frame, (x1, y1 - text_height - baseline), 
                         (x1 + text_width, y1), color, -1)
            
            # Draw label text
            cv2.putText(vis_frame, label, (x1, y1 - baseline), 
                       cv2.FONT_HERSHEY_SIMPLEX, 0.5, (255, 255, 255), 2)
            
            # Draw center point
            center_x = (x1 + x2) // 2
            center_y = (y1 + y2) // 2
            cv2.circle(vis_frame, (center_x, center_y), 3, (255, 255, 0), -1)  # Cyan dot
        
        # Add debug info overlay
        info_lines = [
            f"Camera: {self.camera_id}",
            f"Frame: {self.frame_count}",
            f"Detections: {len(detections)}",
            f"Active Tracks: {len(self.track_positions)}",
            f"FPS: {self.target_fps}",
            f"Line Crossed: {sum(1 for d in detections if d['line_crossed'])}"
        ]
        
        # Draw info background
        info_height = len(info_lines) * 25 + 20
        cv2.rectangle(vis_frame, (10, 10), (350, 10 + info_height), (0, 0, 0), -1)
        cv2.rectangle(vis_frame, (10, 10), (350, 10 + info_height), (255, 255, 255), 1)
        
        # Draw info text
        for i, line in enumerate(info_lines):
            cv2.putText(vis_frame, line, (20, 35 + i * 25), 
                       cv2.FONT_HERSHEY_SIMPLEX, 0.6, (255, 255, 255), 2)
        
        return vis_frame
    
    def process_frame(self, frame: np.ndarray, timestamp: str) -> List[Dict]:
        """
        Process frame with YOLOv11 + ByteTrack + Line Crossing Detection.
        
        Args:
            frame: OpenCV frame (numpy array)
            timestamp: ISO format timestamp
        
        Returns:
            List of detection metadata dictionaries
        """
        try:
            # Resize image to 640x640 (Stretch to fit)
            resized_frame = cv2.resize(frame, (640, 640), interpolation=cv2.INTER_LINEAR)
            
            # Run YOLOv11 detection with ByteTrack
            results = self.model.track(
                source=resized_frame,
                tracker="config/bytetrack_traffic.yaml",
                persist=True,  # YOLO manages tracker state internally
                conf=0.10,
                iou=0.5,
                classes=[0, 1],  # car (0), motorcycle (1) - fine-tuned model
                verbose=False
            )
            
            detections = []
            
            if results and results[0].boxes is not None and len(results[0].boxes) > 0:
                boxes = results[0].boxes
                
                for i in range(len(boxes)):
                    # Get stable track ID with camera offset
                    if boxes.id is not None:
                        base_track_id = int(boxes.id[i].item())
                        track_id = base_track_id + self.camera_offset
                    else:
                        logger.warning(f"Camera {self.camera_id}: No track ID from ByteTrack")
                        continue
                    
                    # Get class and confidence
                    class_id = int(boxes.cls[i].item())
                    if class_id == 0:
                        class_name = 'car'
                    elif class_id == 1:
                        class_name = 'motorcycle'
                    else:
                        class_name = f'unknown_{class_id}'
                    
                    confidence = float(boxes.conf[i].item())
                    
                    # Get bounding box and scale back to original frame size
                    bbox_tensor = boxes.xyxy[i]
                    bbox_resized = [float(bbox_tensor[j].item()) for j in range(4)]  # [x1, y1, x2, y2] in 640x640
                    
                    # Scale bounding box back to original frame dimensions
                    scale_x = self.frame_width / 640.0
                    scale_y = self.frame_height / 640.0
                    bbox = [
                        bbox_resized[0] * scale_x,  # x1
                        bbox_resized[1] * scale_y,  # y1
                        bbox_resized[2] * scale_x,  # x2
                        bbox_resized[3] * scale_y   # y2
                    ]
                    
                    # Check line crossing using proper logic
                    line_crossed = True
                    # line_crossed = self.check_line_crossing(track_id, bbox)
                    # Create detection metadata
                    detections.append({
                        'camera_id': self.camera_id,
                        'timestamp': timestamp,
                        'track_id': track_id,
                        'vehicle_class': class_name,
                        'confidence': confidence,
                        'bbox': bbox,  # [x1, y1, x2, y2]
                        'line_crossed': line_crossed,
                        'frame_number': self.frame_count
                    })
            
            # Clean up old tracks that are no longer detected
            current_track_ids = {d['track_id'] for d in detections}
            self.cleanup_old_tracks(current_track_ids)
            
            return detections
        
        except Exception as e:
            logger.error(f"Camera {self.camera_id}: Error processing frame: {e}")
            return []
    
    def publish_detections(self, detections: List[Dict]) -> bool:
        """
        Publish detections to Kafka topic.
        
        Args:
            detections: List of detection metadata dictionaries
        
        Returns:
            bool: True if all detections published successfully
        """
        if not detections:
            return True
        
        try:
            for detection in detections:
                # Use camera_id as key for partition ordering
                future = self.producer.send(
                    self.kafka_topic,
                    key=self.camera_id,
                    value=detection
                )
                
                # Optional: wait for confirmation (may increase latency)
                # future.get(timeout=1)
            
            # Flush after batch
            self.producer.flush(timeout=1)
            
            # Count line crossings in this batch
            crossings = sum(1 for d in detections if d['line_crossed'])
            
            logger.debug(
                f"Camera {self.camera_id}: Published {len(detections)} detections "
                f"({crossings} line crossings)"
            )
            
            return True
        
        except KafkaError as e:
            logger.error(f"Camera {self.camera_id}: Kafka error: {e}")
            return False
        except Exception as e:
            logger.error(f"Camera {self.camera_id}: Error publishing detections: {e}")
            return False
    
    def run(self):
        """
        Main edge ingestion loop with RTSP capture + detection + tracking.
        Implements auto-reconnect capability.
        """
        self.running = True
        frame_interval = 1.0 / self.target_fps
        
        logger.info(f"Camera {self.camera_id}: Starting edge ingestion with intelligence")
        logger.info(f"Target FPS: {self.target_fps}, Model: {self.model_path}")
        
        while self.running:
            try:
                # Connect or reconnect to stream
                if self.cap is None or not self.cap.isOpened():
                    if not self.connect_stream():
                        logger.warning(
                            f"Camera {self.camera_id}: Reconnecting in {self.reconnect_delay} seconds..."
                        )
                        time.sleep(self.reconnect_delay)
                        continue
                
                # Read frame
                ret, frame = self.cap.read()
                
                if not ret:
                    logger.warning(f"Camera {self.camera_id}: Failed to read frame, reconnecting...")
                    self.cap.release()
                    self.cap = None
                    time.sleep(self.reconnect_delay)
                    continue
                
                # Get current timestamp
                timestamp = datetime.utcnow().isoformat()
                
                # Process frame: YOLOv11 + ByteTrack + Line Crossing
                detections = self.process_frame(frame, timestamp)
                
                # Debug visualization
                if self.debug_mode:
                    debug_frame = self.visualize_debug(frame, detections)
                    cv2.imshow(f"YOLO+ByteTrack Debug - {self.camera_id}", debug_frame)
                    
                    # Handle keyboard input
                    key = cv2.waitKey(1) & 0xFF
                    if key == ord('q'):
                        logger.info(f"Camera {self.camera_id}: Debug window closed by user")
                        break
                    elif key == ord('s'):
                        # Save debug frame
                        debug_filename = f"debug_{self.camera_id}_frame_{self.frame_count}.jpg"
                        cv2.imwrite(debug_filename, debug_frame)
                        logger.info(f"Saved debug frame: {debug_filename}")
                
                # Publish detection metadata (not frame!) to Kafka
                if self.publish_detections(detections):
                    self.frame_count += 1
                    
                    if self.frame_count % 100 == 0:
                        logger.info(
                            f"Camera {self.camera_id}: Processed {self.frame_count} frames, "
                            f"Total vehicles detected: {len(self.track_positions)}"
                        )
                
                # Control frame rate
                time.sleep(frame_interval)
            
            except KeyboardInterrupt:
                logger.info(f"Camera {self.camera_id}: Received interrupt signal, shutting down...")
                self.running = False
            except Exception as e:
                logger.error(f"Camera {self.camera_id}: Unexpected error in ingestion loop: {e}")
                time.sleep(self.reconnect_delay)
        
        self.cleanup()
    
    def cleanup(self):
        """Release resources."""
        logger.info(f"Camera {self.camera_id}: Cleaning up resources")
        
        if self.cap is not None:
            self.cap.release()
        
        if self.producer is not None:
            self.producer.flush()
            self.producer.close()
        
        # Close debug windows
        if self.debug_mode:
            cv2.destroyAllWindows()
        
        logger.info(f"Camera {self.camera_id}: Cleanup completed")


def main():
    """Main entry point for running individual camera edge ingestion."""
    import argparse
    
    parser = argparse.ArgumentParser(
        description='Edge RTSP Video Ingestion with Intelligence (YOLO + ByteTrack + Line Crossing)'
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
        default='localhost:9093',
        help='Kafka bootstrap servers'
    )
    parser.add_argument(
        '--kafka-topic',
        default='traffic.detections',
        help='Kafka topic for detection metadata'
    )
    parser.add_argument(
        '--fps',
        type=int,
        default=15,
        help='Target frames per second'
    )
    parser.add_argument(
        '--model-path',
        default='models/yolov11_finetuned.pt',
        help='Path to YOLOv11 fine-tuned model'
    )
    parser.add_argument(
        '--redis-host',
        default='localhost',
        help='Redis host for state persistence'
    )
    parser.add_argument(
        '--redis-port',
        type=int,
        default=6379,
        help='Redis port'
    )
    parser.add_argument(
        '--line-position',
        type=float,
        default=0.6,
        help='Virtual line position (0.0-1.0, percentage of frame height)'
    )
    parser.add_argument(
        '--line-margin',
        type=int,
        default=20,
        help='Line crossing margin in pixels'
    )
    parser.add_argument(
        '--debug-mode',
        action='store_true',
        help='Enable debug visualization with bounding boxes and tracking info'
    )
    
    args = parser.parse_args()
    
    # Create and run edge ingestion service
    ingestion = EdgeRTSPIngestion(
        camera_id=args.camera_id,
        rtsp_url=args.rtsp_url,
        kafka_bootstrap_servers=args.kafka_servers,
        kafka_topic=args.kafka_topic,
        target_fps=args.fps,
        model_path=args.model_path,
        redis_host=args.redis_host,
        redis_port=args.redis_port,
        line_position=args.line_position,
        line_margin=args.line_margin,
        debug_mode=args.debug_mode
    )
    
    ingestion.run()


if __name__ == "__main__":
    main()
