"""FastAPI application entry point."""
import logging
from contextlib import asynccontextmanager
from typing import List

from fastapi import FastAPI, HTTPException, Depends, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from sqlalchemy.orm import Session

from app.config import settings
from app.database import DatabaseHelper, get_db
from app.schemas import (
    MemoryCreate,
    MemoryResponse,
    MemoryGetRequest,
    ErrorResponse
)
from app.kafka_producer import get_kafka_producer
from app.kafka_consumer import get_kafka_consumer

# Configure logging
logging.basicConfig(
    level=getattr(logging, settings.LOG_LEVEL),
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Lifespan context manager for startup and shutdown events."""
    # Startup
    logger.info("Starting up application...")
    try:
        db_helper = DatabaseHelper()
        db_helper.initialize_database()
        logger.info("Database initialized successfully")
    except Exception as e:
        logger.error(f"Failed to initialize database: {e}")
        raise
    
    # Initialize Kafka producer
    try:
        kafka_producer = get_kafka_producer()
        logger.info("Kafka producer initialized successfully")
    except Exception as e:
        logger.error(f"Failed to initialize Kafka producer: {e}")
        raise
    
    # Start Kafka consumer
    try:
        kafka_consumer = get_kafka_consumer()
        kafka_consumer.start()
        logger.info("Kafka consumer started successfully")
    except Exception as e:
        logger.error(f"Failed to start Kafka consumer: {e}")
        raise
    
    yield
    
    # Shutdown
    logger.info("Shutting down application...")
    try:
        kafka_consumer = get_kafka_consumer()
        kafka_consumer.stop()
        logger.info("Kafka consumer stopped")
    except Exception as e:
        logger.error(f"Error stopping Kafka consumer: {e}")
    
    try:
        kafka_producer = get_kafka_producer()
        kafka_producer.close()
        logger.info("Kafka producer closed")
    except Exception as e:
        logger.error(f"Error closing Kafka producer: {e}")


# Create FastAPI app
app = FastAPI(
    title=settings.APP_NAME,
    version=settings.APP_VERSION,
    description="Production-grade Memory API with PostgreSQL and pgvector support",
    lifespan=lifespan,
    docs_url="/docs",
    redoc_url="/redoc",
)

# Add CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # Configure appropriately for production
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.exception_handler(Exception)
async def global_exception_handler(request, exc):
    """Global exception handler."""
    logger.error(f"Unhandled exception: {exc}", exc_info=True)
    return JSONResponse(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        content={"error": "Internal server error", "detail": str(exc)}
    )


@app.get("/", tags=["Health"])
async def root():
    """Root endpoint."""
    return {
        "message": "Memory API",
        "version": settings.APP_VERSION,
        "status": "healthy"
    }


@app.get("/health", tags=["Health"])
async def health_check():
    """Health check endpoint."""
    return {"status": "healthy", "service": settings.APP_NAME}


@app.post(
    "/memory/add",
    response_model=dict,
    status_code=status.HTTP_202_ACCEPTED,
    tags=["Memory"],
    responses={
        400: {"model": ErrorResponse, "description": "Bad request"},
        500: {"model": ErrorResponse, "description": "Internal server error"}
    }
)
async def add_memory(memory: MemoryCreate):
    """
    Add a new memory by pushing it to Kafka for async processing.
    
    - **category**: Category of the memory (e.g., user_preference, feature)
    - **data**: The actual data/content to store (can be any type)
    - **meta_data**: Optional meta_data dictionary
    
    The memory will be processed asynchronously:
    1. Event is pushed to Kafka
    2. Consumer generates embedding using Gemini
    3. Consumer checks for similar existing memories
    4. If similar memory exists, it's updated; otherwise, a new memory is created
    """
    try:
        kafka_producer = get_kafka_producer()
        
        # Push event to Kafka
        success = kafka_producer.send_memory_event(
            category=memory.category,
            data=memory.data,
            meta_data=memory.meta_data
        )
        
        if not success:
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="Failed to queue memory event"
            )
        
        logger.info(f"Memory event queued: category={memory.category}")
        return {
            "message": "Memory event queued for processing",
            "category": memory.category,
            "status": "accepted"
        }
    except HTTPException:
        raise
    except ValueError as e:
        logger.warning(f"Validation error: {e}")
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=str(e)
        )
    except Exception as e:
        logger.error(f"Error queuing memory event: {e}", exc_info=True)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to queue memory event"
        )


@app.get(
    "/memory/get",
    response_model=MemoryResponse,
    tags=["Memory"],
    responses={
        404: {"model": ErrorResponse, "description": "Memory not found"},
        400: {"model": ErrorResponse, "description": "Bad request"},
        500: {"model": ErrorResponse, "description": "Internal server error"}
    }
)
async def get_memory(
    memory_id: int,
    db: Session = Depends(get_db)
):
    """
    Get a memory by ID.
    
    - **memory_id**: The ID of the memory to retrieve
    """
    try:
        if memory_id <= 0:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="memory_id must be a positive integer"
            )
        
        db_helper = DatabaseHelper(session=db)
        memory = db_helper.get_memory(memory_id=memory_id, session=db)
        
        if memory is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Memory with ID {memory_id} not found"
            )
        
        return MemoryResponse.model_validate(memory)
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error retrieving memory: {e}", exc_info=True)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to retrieve memory"
        )


@app.get(
    "/memory/list",
    response_model=List[MemoryResponse],
    tags=["Memory"],
    responses={
        500: {"model": ErrorResponse, "description": "Internal server error"}
    }
)
async def list_memories(
    limit: int = 100,
    offset: int = 0,
    db: Session = Depends(get_db)
):
    """
    List memories with pagination.
    
    - **limit**: Maximum number of memories to return (default: 100)
    - **offset**: Number of memories to skip (default: 0)
    """
    try:
        if limit < 1 or limit > 1000:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="limit must be between 1 and 1000"
            )
        if offset < 0:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="offset must be non-negative"
            )
        
        db_helper = DatabaseHelper(session=db)
        memories = db_helper.get_memories(limit=limit, offset=offset, session=db)
        
        return [MemoryResponse.model_validate(memory) for memory in memories]
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error listing memories: {e}", exc_info=True)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to list memories"
        )
