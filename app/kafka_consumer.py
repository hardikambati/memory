"""Kafka consumer for memory events."""
import json
import logging
import threading
from typing import Dict, Any, Optional
from kafka import KafkaConsumer
from kafka.errors import KafkaError
from sqlalchemy.orm import Session

from app.config import settings
from app.database import DatabaseHelper
from app.embeddings import get_embedding_generator
from app.models import Memory

logger = logging.getLogger(__name__)


class MemoryKafkaConsumer:
    """Kafka consumer for memory events."""
    
    KAFKA_TOPIC = "memory-add-events"
    SIMILARITY_THRESHOLD = 0.85  # Cosine similarity threshold for considering memories as similar
    
    def __init__(self, bootstrap_servers: Optional[str] = None):
        """
        Initialize Kafka consumer.
        
        Args:
            bootstrap_servers: Kafka bootstrap servers. If not provided, uses KAFKA_BOOTSTRAP_SERVERS from settings.
        """
        self.bootstrap_servers = bootstrap_servers or getattr(
            settings, 'KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092'
        )
        self.running = False
        self.consumer: Optional[KafkaConsumer] = None
        self.thread: Optional[threading.Thread] = None
        
        try:
            self.embedding_generator = get_embedding_generator()
            logger.info("Embedding generator initialized")
        except Exception as e:
            logger.error(f"Failed to initialize embedding generator: {e}", exc_info=True)
            raise
    
    def _initialize_consumer(self):
        """Initialize the Kafka consumer."""
        try:
            self.consumer = KafkaConsumer(
                self.KAFKA_TOPIC,
                bootstrap_servers=self.bootstrap_servers,
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                key_deserializer=lambda k: k.decode('utf-8') if k else None,
                group_id='memory-consumer-group',
                auto_offset_reset='earliest',
                enable_auto_commit=True,
                consumer_timeout_ms=1000,  # Timeout for polling
            )
            logger.info(f"Kafka consumer initialized for topic: {self.KAFKA_TOPIC}")
        except Exception as e:
            logger.error(f"Failed to initialize Kafka consumer: {e}", exc_info=True)
            raise
    
    def _process_event(self, event: Dict[str, Any]) -> bool:
        """
        Process a single memory event.
        
        Args:
            event: The event data containing category, data, and meta_data
            
        Returns:
            True if processed successfully, False otherwise
        """
        try:
            category = event.get('category')
            data = event.get('data')
            meta_data = event.get('meta_data', {})
            
            if not category or data is None:
                logger.warning(f"Invalid event: missing category or data. Event: {event}")
                return False
            
            # Convert data to string for embedding generation
            # Store original data in meta_data for retrieval
            data_str = json.dumps(data) if not isinstance(data, str) else data
            
            logger.info(f"Processing memory event: category={category}, data_type={type(data).__name__}")
            
            # Generate embedding
            try:
                embedding = self.embedding_generator.generate_embedding(data_str)
                logger.debug(f"Generated embedding for category: {category}")
            except Exception as e:
                logger.error(f"Failed to generate embedding: {e}", exc_info=True)
                return False
            
            # Check if similar memory exists
            db_helper = DatabaseHelper()
            similar_memory = self._find_similar_memory(
                category=category,
                query_embedding=embedding,
                db_helper=db_helper
            )
            
            # Store original data in meta_data
            meta_data['original_data'] = data
            
            if similar_memory:
                # Update existing memory
                # Note: similar_memory.id was already accessed in _find_similar_memory while in session
                logger.info(f"Found similar memory (ID: {similar_memory.id}), updating...")
                self._update_memory(
                    memory=similar_memory,
                    content=data_str,
                    embedding=embedding,
                    meta_data=meta_data,
                    db_helper=db_helper
                )
            else:
                # Create new memory
                logger.info(f"No similar memory found, creating new memory for category: {category}")
                self._create_memory(
                    category=category,
                    content=data_str,
                    embedding=embedding,
                    meta_data=meta_data,
                    db_helper=db_helper
                )
            
            return True
            
        except Exception as e:
            logger.error(f"Error processing memory event: {e}", exc_info=True)
            return False
    
    def _find_similar_memory(
        self,
        category: str,
        query_embedding: list,
        db_helper: DatabaseHelper
    ) -> Optional[Memory]:
        """
        Find a similar memory by comparing embeddings.
        
        Args:
            category: Category to filter by
            query_embedding: The embedding vector to compare against
            db_helper: Database helper instance
            
        Returns:
            Similar Memory if found, None otherwise
        """
        try:
            # Search for memories with similar embeddings in the same category
            with db_helper.get_session() as session:
                # Get all memories in the same category with embeddings
                memories = (
                    session.query(Memory)
                    .filter(Memory.category == category)
                    .filter(Memory.embedding.isnot(None))
                    .all()
                )
                
                if not memories:
                    return None
                
                # Find the most similar memory
                best_match = None
                best_similarity = 0.0
                
                for memory in memories:
                    if memory.embedding is None:
                        continue
                    
                    # Calculate cosine similarity
                    similarity = self._cosine_similarity(
                        query_embedding,
                        memory.embedding.tolist() if hasattr(memory.embedding, 'tolist') else list(memory.embedding)
                    )
                    
                    if similarity > best_similarity:
                        best_similarity = similarity
                        best_match = memory
                
                # Return match if similarity exceeds threshold
                if best_similarity >= self.SIMILARITY_THRESHOLD:
                    logger.debug(f"Found similar memory with similarity: {best_similarity:.4f}")
                    # Extract ID while still in session to avoid detached instance error
                    memory_id = best_match.id
                    # Expunge to detach from session (will be merged back in _update_memory)
                    session.expunge(best_match)
                    return best_match
                
                return None
                
        except Exception as e:
            logger.error(f"Error finding similar memory: {e}", exc_info=True)
            return None
    
    def _cosine_similarity(self, vec1: list, vec2: list) -> float:
        """
        Calculate cosine similarity between two vectors.
        
        Args:
            vec1: First vector
            vec2: Second vector
            
        Returns:
            Cosine similarity score between 0 and 1
        """
        try:
            import numpy as np
            
            vec1 = np.array(vec1)
            vec2 = np.array(vec2)
            
            dot_product = np.dot(vec1, vec2)
            norm1 = np.linalg.norm(vec1)
            norm2 = np.linalg.norm(vec2)
            
            if norm1 == 0 or norm2 == 0:
                return 0.0
            
            similarity = dot_product / (norm1 * norm2)
            return float(similarity)
        except Exception as e:
            logger.error(f"Error calculating cosine similarity: {e}", exc_info=True)
            return 0.0
    
    def _create_memory(
        self,
        category: str,
        content: str,
        embedding: list,
        meta_data: dict,
        db_helper: DatabaseHelper
    ):
        """Create a new memory."""
        try:
            with db_helper.get_session() as session:
                memory = db_helper.add_memory(
                    category=category,
                    content=content,
                    embedding=embedding,
                    meta_data=meta_data,
                    session=session
                )
                logger.info(f"Created new memory with ID: {memory.id}")
        except Exception as e:
            logger.error(f"Error creating memory: {e}", exc_info=True)
            raise
    
    def _update_memory(
        self,
        memory: Memory,
        content: str,
        embedding: list,
        meta_data: dict,
        db_helper: DatabaseHelper
    ):
        """Update an existing memory."""
        try:
            with db_helper.get_session() as session:
                # Merge the detached memory object into the new session
                memory = session.merge(memory)
                memory.content = content
                memory.embedding = embedding
                memory.meta_data = meta_data
                session.commit()
                session.refresh(memory)
                logger.info(f"Updated memory with ID: {memory.id}")
        except Exception as e:
            logger.error(f"Error updating memory: {e}", exc_info=True)
            raise
    
    def _consume_loop(self):
        """Main consumption loop."""
        logger.info("Starting Kafka consumer loop...")
        
        while self.running:
            try:
                if self.consumer is None:
                    self._initialize_consumer()
                
                # Poll for messages
                message_pack = self.consumer.poll(timeout_ms=1000)
                
                for topic_partition, messages in message_pack.items():
                    for message in messages:
                        try:
                            event = message.value
                            logger.debug(f"Received event from partition {message.partition}, offset {message.offset}")
                            
                            success = self._process_event(event)
                            
                            if success:
                                logger.debug(f"Successfully processed event from offset {message.offset}")
                            else:
                                logger.warning(f"Failed to process event from offset {message.offset}")
                                
                        except Exception as e:
                            logger.error(f"Error processing message: {e}", exc_info=True)
                
            except KafkaError as e:
                logger.error(f"Kafka error in consumer loop: {e}", exc_info=True)
                # Reinitialize consumer on error
                if self.consumer:
                    try:
                        self.consumer.close()
                    except:
                        pass
                    self.consumer = None
            except Exception as e:
                logger.error(f"Unexpected error in consumer loop: {e}", exc_info=True)
        
        logger.info("Kafka consumer loop stopped")
    
    def start(self):
        """Start the consumer in a background thread."""
        if self.running:
            logger.warning("Consumer is already running")
            return
        
        self.running = True
        self.thread = threading.Thread(target=self._consume_loop, daemon=True)
        self.thread.start()
        logger.info("Kafka consumer started")
    
    def stop(self):
        """Stop the consumer."""
        if not self.running:
            return
        
        self.running = False
        
        if self.consumer:
            try:
                self.consumer.close()
            except Exception as e:
                logger.error(f"Error closing consumer: {e}", exc_info=True)
        
        if self.thread:
            self.thread.join(timeout=5)
        
        logger.info("Kafka consumer stopped")


# Global instance
_kafka_consumer: Optional[MemoryKafkaConsumer] = None


def get_kafka_consumer() -> MemoryKafkaConsumer:
    """Get or create the global Kafka consumer instance."""
    global _kafka_consumer
    if _kafka_consumer is None:
        _kafka_consumer = MemoryKafkaConsumer()
    return _kafka_consumer
