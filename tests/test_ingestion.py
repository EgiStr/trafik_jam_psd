"""
Unit tests for RTSP Ingestion module
"""

import unittest
from unittest.mock import Mock, patch, MagicMock
import numpy as np
import sys
import os

# Add src to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'src', 'ingestion'))

from rtsp_ingestion import RTSPIngestion


class TestRTSPIngestion(unittest.TestCase):
    """Test cases for RTSPIngestion class."""
    
    def setUp(self):
        """Set up test fixtures."""
        self.camera_id = "TEST-CAM-01"
        self.rtsp_url = "rtsp://test:test@localhost:554/stream"
        self.kafka_servers = "localhost:9092"
        
    @patch('rtsp_ingestion.KafkaProducer')
    def test_initialization(self, mock_producer):
        """Test RTSPIngestion initialization."""
        ingestion = RTSPIngestion(
            camera_id=self.camera_id,
            rtsp_url=self.rtsp_url,
            kafka_bootstrap_servers=self.kafka_servers
        )
        
        self.assertEqual(ingestion.camera_id, self.camera_id)
        self.assertEqual(ingestion.rtsp_url, self.rtsp_url)
        self.assertIsNotNone(ingestion.producer)
        
    @patch('rtsp_ingestion.cv2.VideoCapture')
    @patch('rtsp_ingestion.KafkaProducer')
    def test_connect_stream_success(self, mock_producer, mock_capture):
        """Test successful RTSP connection."""
        mock_cap_instance = Mock()
        mock_cap_instance.isOpened.return_value = True
        mock_capture.return_value = mock_cap_instance
        
        ingestion = RTSPIngestion(
            camera_id=self.camera_id,
            rtsp_url=self.rtsp_url,
            kafka_bootstrap_servers=self.kafka_servers
        )
        
        result = ingestion.connect_stream()
        
        self.assertTrue(result)
        mock_capture.assert_called_once_with(self.rtsp_url)
        
    @patch('rtsp_ingestion.cv2.VideoCapture')
    @patch('rtsp_ingestion.KafkaProducer')
    def test_connect_stream_failure(self, mock_producer, mock_capture):
        """Test failed RTSP connection."""
        mock_cap_instance = Mock()
        mock_cap_instance.isOpened.return_value = False
        mock_capture.return_value = mock_cap_instance
        
        ingestion = RTSPIngestion(
            camera_id=self.camera_id,
            rtsp_url=self.rtsp_url,
            kafka_bootstrap_servers=self.kafka_servers
        )
        
        result = ingestion.connect_stream()
        
        self.assertFalse(result)
        
    @patch('rtsp_ingestion.cv2.imencode')
    @patch('rtsp_ingestion.KafkaProducer')
    def test_encode_frame(self, mock_producer, mock_imencode):
        """Test frame encoding to JPEG."""
        mock_imencode.return_value = (True, np.array([1, 2, 3], dtype=np.uint8))
        
        ingestion = RTSPIngestion(
            camera_id=self.camera_id,
            rtsp_url=self.rtsp_url,
            kafka_bootstrap_servers=self.kafka_servers
        )
        
        # Create dummy frame
        frame = np.zeros((480, 640, 3), dtype=np.uint8)
        
        result = ingestion.encode_frame(frame)
        
        self.assertIsNotNone(result)
        self.assertIsInstance(result, str)
        
    @patch('rtsp_ingestion.KafkaProducer')
    def test_publish_frame(self, mock_producer):
        """Test publishing frame to Kafka."""
        mock_future = Mock()
        mock_future.get.return_value = Mock(
            topic='traffic.frames.raw',
            partition=0,
            offset=123
        )
        
        mock_producer_instance = Mock()
        mock_producer_instance.send.return_value = mock_future
        mock_producer.return_value = mock_producer_instance
        
        ingestion = RTSPIngestion(
            camera_id=self.camera_id,
            rtsp_url=self.rtsp_url,
            kafka_bootstrap_servers=self.kafka_servers
        )
        
        result = ingestion.publish_frame(
            frame_data="base64_encoded_frame",
            timestamp="2025-10-31T10:00:00"
        )
        
        self.assertTrue(result)
        mock_producer_instance.send.assert_called_once()


if __name__ == '__main__':
    unittest.main()
