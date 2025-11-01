"""
Kafka to PostgreSQL Sink
Consumes processed traffic data from Kafka and writes to PostgreSQL
Lightweight version optimized for laptop deployment
"""
import json
import logging
import os
from typing import Dict, Any
from datetime import datetime

import psycopg2
from psycopg2 import pool
from kafka import KafkaConsumer
from kafka.errors import KafkaError

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class PostgresSink:
    """PostgreSQL sink for traffic data"""
    
    def __init__(
        self,
        host: str,
        database: str,
        username: str,
        password: str,
        port: int = 5432,
        kafka_bootstrap_servers: str = 'localhost:9092',
        kafka_topic: str = 'traffic-output'
    ):
        self.host = host
        self.port = port
        self.database = database
        self.username = username
        self.password = password
        self.kafka_bootstrap_servers = kafka_bootstrap_servers
        self.kafka_topic = kafka_topic
        self.connection = None
        self.consumer = None
        
    def connect_db(self):
        """Connect to PostgreSQL"""
        try:
            self.connection = psycopg2.connect(
                host=self.host,
                port=self.port,
                database=self.database,
                user=self.username,
                password=self.password,
                connect_timeout=10
            )
            self.connection.autocommit = False
            logger.info(f"Connected to PostgreSQL at {self.host}:{self.port}/{self.database}")
        except Exception as e:
            logger.error(f"Failed to connect to PostgreSQL: {e}")
            raise
            
    def setup_kafka_consumer(self):
        """Setup Kafka consumer"""
        try:
            self.consumer = KafkaConsumer(
                self.kafka_topic,
                bootstrap_servers=self.kafka_bootstrap_servers,
                value_deserializer=lambda x: json.loads(x.decode('utf-8')),
                auto_offset_reset='latest',
                enable_auto_commit=True,
                group_id='postgres-sink-group',
                max_poll_records=100  # Process in batches for efficiency
            )
            logger.info(f"Connected to Kafka topic: {self.kafka_topic}")
        except KafkaError as e:
            logger.error(f"Failed to connect to Kafka: {e}")
            raise
            
    def get_camera_key(self, camera_id: str) -> int:
        """Get camera_key from camera_id"""
        cursor = self.connection.cursor()
        try:
            cursor.execute(
                "SELECT camera_key FROM dim_camera WHERE camera_id = %s",
                (camera_id,)
            )
            result = cursor.fetchone()
            
            if result:
                return result[0]
            else:
                logger.warning(f"Camera {camera_id} not found in database")
                return None
        finally:
            cursor.close()
            
    def insert_traffic_fact(self, data: Dict[str, Any]):
        """Insert traffic data into fact table"""
        try:
            camera_id = data.get('camera_id')
            timestamp = data.get('timestamp')
            car_count = data.get('car_count', 0)
            motorcycle_count = data.get('motorcycle_count', 0)
            
            # Get camera_key
            camera_key = self.get_camera_key(camera_id)
            if camera_key is None:
                logger.warning(f"Skipping insert for unknown camera: {camera_id}")
                return
                
            # Parse timestamp
            if isinstance(timestamp, str):
                # Handle various timestamp formats
                timestamp = timestamp.replace('Z', '+00:00')
                try:
                    timestamp = datetime.fromisoformat(timestamp)
                except:
                    timestamp = datetime.strptime(timestamp, '%Y-%m-%d %H:%M:%S')
            
            cursor = self.connection.cursor()
            try:
                cursor.execute(
                    """
                    INSERT INTO fact_traffic (camera_key, timestamp, car_count, motorcycle_count)
                    VALUES (%s, %s, %s, %s)
                    """,
                    (camera_key, timestamp, car_count, motorcycle_count)
                )
                self.connection.commit()
                
                logger.info(
                    f"Inserted traffic data: camera={camera_id}, "
                    f"cars={car_count}, motorcycles={motorcycle_count}, "
                    f"timestamp={timestamp}"
                )
            finally:
                cursor.close()
            
        except Exception as e:
            logger.error(f"Failed to insert traffic data: {e}")
            self.connection.rollback()
            
    def run(self):
        """Main processing loop"""
        logger.info("Starting PostgreSQL sink...")
        
        self.connect_db()
        self.setup_kafka_consumer()
        
        logger.info("Listening for messages from Kafka...")
        
        try:
            for message in self.consumer:
                data = message.value
                self.insert_traffic_fact(data)
                
        except KeyboardInterrupt:
            logger.info("Shutting down gracefully...")
        except Exception as e:
            logger.error(f"Error in processing loop: {e}")
            # Try to reconnect
            logger.info("Attempting to reconnect...")
            try:
                self.connect_db()
            except Exception as reconnect_error:
                logger.error(f"Reconnection failed: {reconnect_error}")
        finally:
            self.cleanup()
            
    def cleanup(self):
        """Cleanup resources"""
        if self.consumer:
            self.consumer.close()
            logger.info("Kafka consumer closed")
            
        if self.connection:
            self.connection.close()
            logger.info("Database connection closed")


def main():
    # Get configuration from environment variables
    host = os.getenv('POSTGRES_HOST', 'localhost')
    port = int(os.getenv('POSTGRES_PORT', '5432'))
    database = os.getenv('POSTGRES_DB', 'traffic_analytics')
    username = os.getenv('POSTGRES_USER', 'traffic_user')
    password = os.getenv('POSTGRES_PASSWORD', 'traffic_password')
    kafka_bootstrap = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
    kafka_topic = os.getenv('KAFKA_OUTPUT_TOPIC', 'traffic-output')
    
    sink = PostgresSink(
        host=host,
        port=port,
        database=database,
        username=username,
        password=password,
        kafka_bootstrap_servers=kafka_bootstrap,
        kafka_topic=kafka_topic
    )
    
    sink.run()


if __name__ == "__main__":
    main()

import json
import logging
import pyodbc
from datetime import datetime
from kafka import KafkaConsumer
from typing import Dict, Optional

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class SQLServerSink:
    """Consumes Kafka messages and writes to SQL Server."""
    
    def __init__(
        self,
        kafka_bootstrap_servers: str,
        kafka_topic: str,
        sql_server: str,
        sql_database: str,
        sql_user: str,
        sql_password: str,
        consumer_group: str = "sqlserver-sink"
    ):
        """
        Initialize SQL Server sink.
        
        Args:
            kafka_bootstrap_servers: Kafka broker addresses
            kafka_topic: Kafka topic to consume from
            sql_server: SQL Server host
            sql_database: Database name
            sql_user: Database user
            sql_password: Database password
            consumer_group: Kafka consumer group ID
        """
        self.kafka_topic = kafka_topic
        
        # Initialize Kafka consumer
        self.consumer = KafkaConsumer(
            kafka_topic,
            bootstrap_servers=kafka_bootstrap_servers,
            group_id=consumer_group,
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
        
        # SQL Server connection string
        self.connection_string = (
            f"DRIVER={{ODBC Driver 17 for SQL Server}};"
            f"SERVER={sql_server};"
            f"DATABASE={sql_database};"
            f"UID={sql_user};"
            f"PWD={sql_password}"
        )
        
        self.conn: Optional[pyodbc.Connection] = None
        self.connect_db()
        
        logger.info(f"Initialized SQLServerSink for topic: {kafka_topic}")
    
    def connect_db(self) -> bool:
        """Connect to SQL Server."""
        try:
            self.conn = pyodbc.connect(self.connection_string)
            logger.info("Successfully connected to SQL Server")
            return True
        except Exception as e:
            logger.error(f"Failed to connect to SQL Server: {e}")
            return False
    
    def get_camera_key(self, camera_id: str) -> Optional[int]:
        """
        Get camera key from dim_camera table.
        
        Args:
            camera_id: Camera identifier
            
        Returns:
            Camera key or None
        """
        try:
            cursor = self.conn.cursor()
            
            query = "SELECT camera_key FROM dim_camera WHERE camera_id = ?"
            cursor.execute(query, (camera_id,))
            
            result = cursor.fetchone()
            
            if result:
                return result[0]
            else:
                logger.warning(f"Camera not found in dimension: {camera_id}")
                return None
                
        except Exception as e:
            logger.error(f"Error getting camera key: {e}")
            return None
    
    def insert_traffic_fact(self, data: Dict) -> bool:
        """
        Insert traffic count into fact table (FR-12).
        
        Args:
            data: Traffic count data
            
        Returns:
            True if successful
        """
        try:
            camera_id = data.get('camera_id')
            timestamp = data.get('timestamp')
            car_count = data.get('car_count', 0)
            motorcycle_count = data.get('motorcycle_count', 0)
            
            # Get camera key
            camera_key = self.get_camera_key(camera_id)
            
            if camera_key is None:
                return False
            
            # Parse timestamp
            if isinstance(timestamp, str):
                timestamp = datetime.fromisoformat(timestamp.replace('Z', '+00:00'))
            
            # Insert into fact table
            cursor = self.conn.cursor()
            
            insert_query = """
                INSERT INTO fact_traffic 
                (camera_key, timestamp, car_count, motorcycle_count)
                VALUES (?, ?, ?, ?)
            """
            
            cursor.execute(
                insert_query,
                (camera_key, timestamp, car_count, motorcycle_count)
            )
            
            self.conn.commit()
            
            logger.debug(
                f"Inserted: camera={camera_id}, "
                f"cars={car_count}, motorcycles={motorcycle_count}"
            )
            
            return True
            
        except Exception as e:
            logger.error(f"Error inserting traffic fact: {e}")
            self.conn.rollback()
            return False
    
    def run(self):
        """Main consumer loop."""
        logger.info("Starting Kafka consumer...")
        
        try:
            for message in self.consumer:
                data = message.value
                
                # Insert into database
                self.insert_traffic_fact(data)
                
        except KeyboardInterrupt:
            logger.info("Received interrupt signal, shutting down...")
        except Exception as e:
            logger.error(f"Error in consumer loop: {e}")
        finally:
            self.cleanup()
    
    def cleanup(self):
        """Close connections."""
        logger.info("Cleaning up resources...")
        
        if self.consumer:
            self.consumer.close()
        
        if self.conn:
            self.conn.close()
        
        logger.info("Cleanup completed")


def main():
    """Main entry point."""
    import argparse
    
    parser = argparse.ArgumentParser(
        description='Kafka to SQL Server Sink'
    )
    parser.add_argument(
        '--kafka-servers',
        default='localhost:9092',
        help='Kafka bootstrap servers'
    )
    parser.add_argument(
        '--kafka-topic',
        default='traffic.counts',
        help='Kafka topic to consume'
    )
    parser.add_argument(
        '--sql-server',
        default='localhost',
        help='SQL Server host'
    )
    parser.add_argument(
        '--sql-database',
        default='TrafficAnalytics',
        help='Database name'
    )
    parser.add_argument(
        '--sql-user',
        default='sa',
        help='Database user'
    )
    parser.add_argument(
        '--sql-password',
        required=True,
        help='Database password'
    )
    
    args = parser.parse_args()
    
    sink = SQLServerSink(
        kafka_bootstrap_servers=args.kafka_servers,
        kafka_topic=args.kafka_topic,
        sql_server=args.sql_server,
        sql_database=args.sql_database,
        sql_user=args.sql_user,
        sql_password=args.sql_password
    )
    
    sink.run()


if __name__ == "__main__":
    main()
