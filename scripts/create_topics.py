#!/usr/bin/env python3
"""
Create Kafka Topics (Edge Architecture v3.0)
Script to create required Kafka topics with proper configuration.

Changes from v2.1:
- Removed traffic.frames.raw topic (edge publishes detection metadata, not frames)
- Kept traffic.detections topic (edge detection metadata)
- Removed traffic.counts topic (aggregation writes directly to PostgreSQL)
"""

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def create_topics(bootstrap_servers: str = "localhost:9093"):
    """
    Create Kafka topics for traffic flow analysis (Edge Architecture v3.0).
    
    Architecture:
    - Edge nodes publish detection metadata to traffic.detections
    - Spark Streaming consumes from traffic.detections and writes to PostgreSQL
    
    Args:
        bootstrap_servers: Kafka bootstrap servers
    """
    admin_client = KafkaAdminClient(
        bootstrap_servers=bootstrap_servers,
        client_id='topic-creator-v3'
    )
    
    # Define topics for Edge Architecture
    topics = [
        NewTopic(
            name="traffic.detections",
            num_partitions=3,
            replication_factor=1,
            topic_configs={
                'retention.ms': '86400000',  # 24 hours
                'compression.type': 'snappy',
                'max.message.bytes': '1048576'  # 1MB (JSON metadata, much smaller than frames)
            }
        )
    ]
    
    # Create topics
    for topic in topics:
        try:
            admin_client.create_topics([topic], validate_only=False)
            logger.info(f"✓ Created topic: {topic.name}")
        except TopicAlreadyExistsError:
            logger.warning(f"Topic already exists: {topic.name}")
        except Exception as e:
            logger.error(f"Error creating topic {topic.name}: {e}")
    
    # List all topics
    logger.info("\nExisting topics:")
    existing_topics = admin_client.list_topics()
    for topic in existing_topics:
        logger.info(f"  - {topic}")
    
    admin_client.close()
    logger.info("\n✓ Topic creation completed!")
    logger.info("\nEdge Architecture v3.0:")
    logger.info("  Edge → traffic.detections (JSON metadata) → Spark → PostgreSQL")


if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(description="Create Kafka topics (Edge Architecture v3.0)")
    parser.add_argument(
        "--bootstrap-servers",
        default="localhost:9093",
        help="Kafka bootstrap servers"
    )
    
    args = parser.parse_args()
    
    create_topics(args.bootstrap_servers)
