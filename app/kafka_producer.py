"""Kafka producer for memory events."""
import json
import logging
from typing import Dict, Any, Optional
from kafka import KafkaProducer
from kafka.errors import KafkaError
from app.config import settings

logger = logging.getLogger(__name__)


class MemoryKafkaProducer:
    """Kafka producer for memory events."""
    
    KAFKA_TOPIC = "memory-add-events"
    
    def __init__(self, bootstrap_servers: Optional[str] = None):
        """
        Initialize Kafka producer.
        
        Args:
            bootstrap_servers: Kafka bootstrap servers. If not provided, uses KAFKA_BOOTSTRAP_SERVERS from settings.
        """
        self.bootstrap_servers = bootstrap_servers or getattr(
            settings, 'KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092'
        )
        
        try:
            self.producer = KafkaProducer(
                bootstrap_servers=self.bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda k: k.encode('utf-8') if k else None,
                acks='all',  # Wait for all replicas to acknowledge
                retries=3,
                max_in_flight_requests_per_connection=1,
            )
            logger.info(f"Kafka producer initialized with bootstrap servers: {self.bootstrap_servers}")
        except Exception as e:
            logger.error(f"Failed to initialize Kafka producer: {e}", exc_info=True)
            raise
    
    def send_memory_event(
        self,
        category: str,
        data: Any,
        meta_data: Optional[Dict[str, Any]] = None
    ) -> bool:
        """
        Send a memory add event to Kafka.
        
        Args:
            category: Category of the memory
            data: The actual data/content
            meta_data: Optional meta_data dictionary
            
        Returns:
            True if message was sent successfully, False otherwise
        """
        try:
            # Prepare the event payload
            event = {
                "category": category,
                "data": data,
                "meta_data": meta_data or {}
            }
            
            # Use category as the key for partitioning (memories of same category go to same partition)
            key = category
            
            # Send to Kafka
            future = self.producer.send(
                self.KAFKA_TOPIC,
                key=key,
                value=event
            )
            
            # Wait for the message to be sent
            record_metadata = future.get(timeout=10)
            
            logger.info(
                f"Memory event sent successfully. Topic: {record_metadata.topic}, "
                f"Partition: {record_metadata.partition}, Offset: {record_metadata.offset}"
            )
            return True
            
        except KafkaError as e:
            logger.error(f"Kafka error while sending memory event: {e}", exc_info=True)
            return False
        except Exception as e:
            logger.error(f"Error sending memory event: {e}", exc_info=True)
            return False
    
    def close(self):
        """Close the Kafka producer."""
        try:
            self.producer.flush(timeout=10)
            self.producer.close()
            logger.info("Kafka producer closed")
        except Exception as e:
            logger.error(f"Error closing Kafka producer: {e}", exc_info=True)


# Global instance
_kafka_producer: Optional[MemoryKafkaProducer] = None


def get_kafka_producer() -> MemoryKafkaProducer:
    """Get or create the global Kafka producer instance."""
    global _kafka_producer
    if _kafka_producer is None:
        _kafka_producer = MemoryKafkaProducer()
    return _kafka_producer
