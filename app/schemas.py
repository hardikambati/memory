"""Pydantic schemas for request/response validation."""
from datetime import datetime
from typing import Optional, Dict, Any, List
from pydantic import BaseModel, Field, field_validator


class MemoryCreate(BaseModel):
    """Schema for creating a memory."""
    category: str = Field(..., min_length=1, description="Category of the memory (e.g., user_preference, feature)")
    data: Any = Field(..., description="The actual data/content to store (can be any type)")
    meta_data: Optional[Dict[str, Any]] = Field(
        default_factory=dict,
        description="Optional meta_data dictionary"
    )
    
    @field_validator('category')
    @classmethod
    def validate_category(cls, v: str) -> str:
        """Validate category is not empty."""
        if not v or not v.strip():
            raise ValueError("Category cannot be empty")
        return v.strip()
    
    @field_validator('data')
    @classmethod
    def validate_data(cls, v: Any) -> Any:
        """Validate data is provided."""
        if v is None:
            raise ValueError("Data cannot be None")
        return v


class MemoryResponse(BaseModel):
    """Schema for memory response."""
    id: int
    category: str
    content: str
    embedding: Optional[List[float]] = None
    meta_data: Dict[str, Any]
    created_at: datetime
    updated_at: datetime
    
    class Config:
        from_attributes = True


class MemoryGetRequest(BaseModel):
    """Schema for getting a memory."""
    memory_id: int = Field(..., gt=0, description="The memory ID to retrieve")


class ErrorResponse(BaseModel):
    """Schema for error responses."""
    error: str
    detail: Optional[str] = None
