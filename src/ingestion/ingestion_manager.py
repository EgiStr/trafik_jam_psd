"""
Ingestion Manager (Edge Intelligence v3.0)
Manages multiple RTSP ingestion processes with edge-based intelligence.
Each camera process runs YOLOv11 + ByteTrack + Line Crossing Detection at edge.

Architecture: Edge-First
- RTSP capture → YOLOv11 detection → ByteTrack tracking → Line crossing → Kafka (metadata only)
"""

import yaml
import logging
import multiprocessing
from typing import List, Dict
import sys
import os

# Add src to path for imports
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', '..'))

from src.ingestion.edge_rtsp_ingestion import EdgeRTSPIngestion

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def run_camera_ingestion(camera_config: Dict, kafka_servers: str, redis_host: str, redis_port: int, debug_mode: bool = False):
    """
    Run edge ingestion for a single camera in a separate process.
    Includes YOLOv11 detection, ByteTrack tracking, and line crossing detection.
    
    Args:
        camera_config: Camera configuration dictionary
        kafka_servers: Kafka bootstrap servers
        redis_host: Redis host for state persistence
        redis_port: Redis port
        debug_mode: Enable debug visualization
    """
    ingestion = EdgeRTSPIngestion(
        camera_id=camera_config['camera_id'],
        rtsp_url=camera_config['rtsp_url'],
        kafka_bootstrap_servers=kafka_servers,
        kafka_topic='traffic.detections',  # Publish detections, not frames
        target_fps=camera_config.get('fps', 15),
        model_path=camera_config.get('model_path', 'models/yolov11_finetuned.pt'),
        redis_host=redis_host,
        redis_port=redis_port,
        line_position=camera_config.get('line_position', 0.6),
        line_margin=camera_config.get('line_margin', 20),
        debug_mode=debug_mode
    )
    
    ingestion.run()


class IngestionManager:
    """Manages multiple camera edge ingestion processes."""
    
    def __init__(self, config_path: str, debug_mode: bool = False):
        """
        Initialize ingestion manager.
        
        Args:
            config_path: Path to cameras configuration YAML file
            debug_mode: Enable debug visualization for all cameras
        """
        self.config_path = config_path
        self.debug_mode = debug_mode
        self.processes: List[multiprocessing.Process] = []
        self.cameras = []
        self.kafka_servers = ""
        self.redis_host = "localhost"
        self.redis_port = 6379
        
        self.load_config()
    
    def load_config(self):
        """Load camera configurations from YAML file."""
        try:
            with open(self.config_path, 'r') as f:
                config = yaml.safe_load(f)
            
            self.kafka_servers = config['kafka']['bootstrap_servers']
            self.cameras = config['cameras']
            
            # Load Redis config if available
            if 'redis' in config:
                self.redis_host = config['redis'].get('host', 'localhost')
                self.redis_port = config['redis'].get('port', 6379)
            
            logger.info(f"Loaded configuration for {len(self.cameras)} cameras")
            logger.info(f"Kafka servers: {self.kafka_servers}")
            logger.info(f"Redis: {self.redis_host}:{self.redis_port}")
            
        except Exception as e:
            logger.error(f"Error loading configuration: {e}")
            raise
    
    def start_all(self):
        """Start edge ingestion processes for all cameras."""
        logger.info("Starting edge ingestion for all cameras...")
        logger.info("Architecture: RTSP → YOLOv11 → ByteTrack → Line Crossing → Kafka (detections)")
        
        for camera in self.cameras:
            process = multiprocessing.Process(
                target=run_camera_ingestion,
                args=(camera, self.kafka_servers, self.redis_host, self.redis_port, self.debug_mode),
                name=f"edge-ingestion-{camera['camera_id']}"
            )
            
            process.start()
            self.processes.append(process)
            
            logger.info(f"Started edge ingestion process for camera: {camera['camera_id']}")
        
        logger.info(f"All {len(self.processes)} edge ingestion processes started")
    
    def stop_all(self):
        """Stop all edge ingestion processes."""
        logger.info("Stopping all edge ingestion processes...")
        
        for process in self.processes:
            if process.is_alive():
                process.terminate()
                process.join(timeout=10)
                
                if process.is_alive():
                    process.kill()
                    process.join()
        
        logger.info("All edge ingestion processes stopped")
    
    def monitor(self):
        """Monitor running processes and restart if needed."""
        import time
        
        try:
            while True:
                for i, process in enumerate(self.processes):
                    if not process.is_alive():
                        logger.warning(
                            f"Process {process.name} died, restarting..."
                        )
                        
                        # Restart the process
                        camera = self.cameras[i]
                        new_process = multiprocessing.Process(
                            target=run_camera_ingestion,
                            args=(camera, self.kafka_servers, self.redis_host, self.redis_port, self.debug_mode),
                            name=f"edge-ingestion-{camera['camera_id']}"
                        )
                        
                        new_process.start()
                        self.processes[i] = new_process
                
                time.sleep(10)  # Check every 10 seconds
                
        except KeyboardInterrupt:
            logger.info("Received interrupt, stopping all processes...")
            self.stop_all()


def main():
    """Main entry point."""
    import argparse
    
    parser = argparse.ArgumentParser(
        description='Ingestion Manager (Edge Intelligence v3.0) - Manages multiple camera edge ingestion'
    )
    parser.add_argument(
        '--config',
        default='config/cameras.yaml',
        help='Path to cameras configuration file'
    )
    parser.add_argument(
        '--debug-mode',
        action='store_true',
        help='Enable debug visualization for all cameras'
    )
    
    args = parser.parse_args()
    
    manager = IngestionManager(args.config, args.debug_mode)
    manager.start_all()
    manager.monitor()


if __name__ == "__main__":
    main()
