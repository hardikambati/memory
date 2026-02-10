"""SQLAlchemy models for the application."""
from datetime import datetime
from typing import Optional, Dict, Any

from sqlalchemy import Column, Integer, String, DateTime, JSON, Text
from sqlalchemy.sql import func
from pgvector.sqlalchemy import Vector

from app.database import Base


class Memory(Base):
    """Memory model with vector embedding support."""
    
    __tablename__ = "memories"
    
    id = Column(Integer, primary_key=True, index=True)
    category = Column(String(255), nullable=False, index=True)  # e.g., user_preference, feature, etc.
    content = Column(Text, nullable=False, index=True)
    embedding = Column(Vector(3072), nullable=True)  # Gemini embedding dimension (gemini-embedding-001)
    meta_data = Column('meta_data', JSON, nullable=False, default=dict)  # Column name is 'meta_data', attribute is 'meta_data'
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at = Column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False
    )
    
    def __repr__(self) -> str:
        return f"<Memory(id={self.id}, content={self.content[:50]}...)>"
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert memory to dictionary."""
        return {
            "id": self.id,
            "category": self.category,
            "content": self.content,
            "meta_data": self.meta_data,
            "created_at": self.created_at.isoformat() if self.created_at else None,
            "updated_at": self.updated_at.isoformat() if self.updated_at else None,
        }
