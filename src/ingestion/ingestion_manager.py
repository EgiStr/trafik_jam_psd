"""
Ingestion Manager
Manages multiple RTSP ingestion processes for multiple cameras.
"""

import yaml
import logging
import multiprocessing
from typing import List, Dict
import sys
import os

# Add src to path for imports
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', '..'))

from src.ingestion.rtsp_ingestion import RTSPIngestion

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def run_camera_ingestion(camera_config: Dict, kafka_servers: str):
    """
    Run ingestion for a single camera in a separate process.
    
    Args:
        camera_config: Camera configuration dictionary
        kafka_servers: Kafka bootstrap servers
    """
    ingestion = RTSPIngestion(
        camera_id=camera_config['camera_id'],
        rtsp_url=camera_config['rtsp_url'],
        kafka_bootstrap_servers=kafka_servers,
        target_fps=camera_config.get('fps', 15)
    )
    
    ingestion.run()


class IngestionManager:
    """Manages multiple camera ingestion processes."""
    
    def __init__(self, config_path: str):
        """
        Initialize ingestion manager.
        
        Args:
            config_path: Path to cameras configuration YAML file
        """
        self.config_path = config_path
        self.processes: List[multiprocessing.Process] = []
        self.cameras = []
        self.kafka_servers = ""
        
        self.load_config()
    
    def load_config(self):
        """Load camera configurations from YAML file."""
        try:
            with open(self.config_path, 'r') as f:
                config = yaml.safe_load(f)
            
            self.kafka_servers = config['kafka']['bootstrap_servers']
            self.cameras = config['cameras']
            
            logger.info(f"Loaded configuration for {len(self.cameras)} cameras")
            
        except Exception as e:
            logger.error(f"Error loading configuration: {e}")
            raise
    
    def start_all(self):
        """Start ingestion processes for all cameras."""
        logger.info("Starting ingestion for all cameras...")
        
        for camera in self.cameras:
            process = multiprocessing.Process(
                target=run_camera_ingestion,
                args=(camera, self.kafka_servers),
                name=f"ingestion-{camera['camera_id']}"
            )
            
            process.start()
            self.processes.append(process)
            
            logger.info(f"Started ingestion process for camera: {camera['camera_id']}")
        
        logger.info(f"All {len(self.processes)} ingestion processes started")
    
    def stop_all(self):
        """Stop all ingestion processes."""
        logger.info("Stopping all ingestion processes...")
        
        for process in self.processes:
            if process.is_alive():
                process.terminate()
                process.join(timeout=10)
                
                if process.is_alive():
                    process.kill()
                    process.join()
        
        logger.info("All ingestion processes stopped")
    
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
                            args=(camera, self.kafka_servers),
                            name=f"ingestion-{camera['camera_id']}"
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
        description='Ingestion Manager - Manages multiple camera ingestion'
    )
    parser.add_argument(
        '--config',
        default='config/cameras.yaml',
        help='Path to cameras configuration file'
    )
    
    args = parser.parse_args()
    
    manager = IngestionManager(args.config)
    manager.start_all()
    manager.monitor()


if __name__ == "__main__":
    main()
