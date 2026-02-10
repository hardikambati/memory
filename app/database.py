"""Database connection and helper methods."""
import logging
from typing import List, Optional, TYPE_CHECKING
from contextlib import contextmanager

from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker, Session, declarative_base
from sqlalchemy.pool import QueuePool

from app.config import settings

if TYPE_CHECKING:
    from app.models import Memory

logger = logging.getLogger(__name__)

Base = declarative_base()

# Create engine with connection pooling
engine = create_engine(
    settings.database_url,
    poolclass=QueuePool,
    pool_size=settings.DB_POOL_SIZE,
    max_overflow=settings.DB_MAX_OVERFLOW,
    pool_timeout=settings.DB_POOL_TIMEOUT,
    pool_recycle=settings.DB_POOL_RECYCLE,
    echo=settings.DEBUG,
)

# Create session factory
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)


class DatabaseHelper:
    """Database helper class with methods for memory operations."""
    
    def __init__(self, session: Optional[Session] = None):
        """
        Initialize database helper.
        
        Args:
            session: Optional SQLAlchemy session. If not provided, creates a new one.
        """
        self._session = session
        self._own_session = session is None
    
    @contextmanager
    def get_session(self):
        """Get database session context manager."""
        if self._session:
            yield self._session
        else:
            session = SessionLocal()
            try:
                yield session
                session.commit()
            except Exception:
                session.rollback()
                raise
            finally:
                session.close()
    
    def initialize_database(self):
        """Initialize database tables and extensions."""
        try:
            with engine.connect() as conn:
                # Enable pgvector extension
                conn.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
                conn.commit()
            
            # Import models to register them with Base
            from app import models  # noqa: F401
            
            # Create all tables
            Base.metadata.create_all(bind=engine)
            logger.info("Database initialized successfully")
        except Exception as e:
            logger.error(f"Error initializing database: {e}")
            raise
    
    def add_memory(
        self,
        category: str,
        content: str,
        embedding: Optional[List[float]] = None,
        meta_data: Optional[dict] = None,
        session: Optional[Session] = None
    ) -> "Memory":
        """
        Add a new memory to the database.
        
        Args:
            category: Category of the memory
            content: The memory content/text
            embedding: Optional vector embedding for the memory
            meta_data: Optional meta_data dictionary
            session: Optional database session
            
        Returns:
            Memory: The created memory object
        """
        from app.models import Memory
        
        memory = Memory(
            category=category,
            content=content,
            embedding=embedding,
            meta_data=meta_data or {}
        )
        
        if session:
            session.add(memory)
            session.commit()
            session.refresh(memory)
            return memory
        
        with self.get_session() as session:
            session.add(memory)
            session.commit()
            session.refresh(memory)
            return memory
    
    def get_memory(
        self,
        memory_id: int,
        session: Optional[Session] = None
    ) -> Optional["Memory"]:
        """
        Get a memory by ID.
        
        Args:
            memory_id: The memory ID
            session: Optional database session
            
        Returns:
            Memory or None if not found (embedding excluded)
        """
        from app.models import Memory
        
        if session:
            memory = session.query(Memory).filter(Memory.id == memory_id).first()
        else:
            with self.get_session() as session:
                memory = session.query(Memory).filter(Memory.id == memory_id).first()
        
        if memory:
            memory.embedding = None  # Exclude embedding from response
        return memory
    
    def get_memories(
        self,
        limit: int = 100,
        offset: int = 0,
        session: Optional[Session] = None
    ) -> List["Memory"]:
        """
        Get multiple memories with pagination.
        
        Args:
            limit: Maximum number of memories to return
            offset: Number of memories to skip
            session: Optional database session
            
        Returns:
            List of Memory objects (embeddings excluded)
        """
        from app.models import Memory
        
        if session:
            memories = (
                session.query(Memory)
                .order_by(Memory.created_at.desc())
                .offset(offset)
                .limit(limit)
                .all()
            )
        else:
            with self.get_session() as session:
                memories = (
                    session.query(Memory)
                    .order_by(Memory.created_at.desc())
                    .offset(offset)
                    .limit(limit)
                    .all()
                )
        
        # Exclude embeddings from response
        for memory in memories:
            memory.embedding = None
        
        return memories
    
    def search_memories_by_embedding(
        self,
        query_embedding: List[float],
        limit: int = 10,
        session: Optional[Session] = None
    ) -> List["Memory"]:
        """
        Search memories by vector similarity.
        
        Args:
            query_embedding: The query vector embedding
            limit: Maximum number of results to return
            session: Optional database session
            
        Returns:
            List of Memory objects ordered by similarity
        """
        from app.models import Memory
        
        if session:
            return (
                session.query(Memory)
                .filter(Memory.embedding.isnot(None))
                .order_by(Memory.embedding.cosine_distance(query_embedding))
                .limit(limit)
                .all()
            )
        
        with self.get_session() as session:
            return (
                session.query(Memory)
                .filter(Memory.embedding.isnot(None))
                .order_by(Memory.embedding.cosine_distance(query_embedding))
                .limit(limit)
                .all()
            )
    
    def delete_memory(
        self,
        memory_id: int,
        session: Optional[Session] = None
    ) -> bool:
        """
        Delete a memory by ID.
        
        Args:
            memory_id: The memory ID to delete
            session: Optional database session
            
        Returns:
            True if deleted, False if not found
        """
        from app.models import Memory
        
        if session:
            memory = session.query(Memory).filter(Memory.id == memory_id).first()
            if memory:
                session.delete(memory)
                session.commit()
                return True
            return False
        
        with self.get_session() as session:
            memory = session.query(Memory).filter(Memory.id == memory_id).first()
            if memory:
                session.delete(memory)
                session.commit()
                return True
            return False


# Dependency for FastAPI
def get_db():
    """Get database session dependency for FastAPI."""
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()
