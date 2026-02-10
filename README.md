# Memory API

A production-grade FastAPI application with PostgreSQL and pgvector support for storing and retrieving memories with vector embeddings.

## Features

- **FastAPI** - Modern, fast web framework for building APIs
- **PostgreSQL** - Robust relational database
- **pgvector** - Vector similarity search support
- **SQLAlchemy** - Python SQL toolkit and ORM
- **Docker Compose** - Easy deployment with containerized services
- **Production-ready** - Error handling, logging, health checks, and more

## API Endpoints

### 1. Add Memory
```
POST /memory/add
```

Request body:
```json
{
  "content": "Your memory content here",
  "embedding": [0.1, 0.2, ...],  // Optional
  "metadata": {}  // Optional
}
```

Response:
```json
{
  "id": 1,
  "content": "Your memory content here",
  "embedding": [0.1, 0.2, ...],
  "metadata": {},
  "created_at": "2024-01-01T00:00:00",
  "updated_at": "2024-01-01T00:00:00"
}
```

### 2. Get Memory
```
GET /memory/get?memory_id=1
```

Response:
```json
{
  "id": 1,
  "content": "Your memory content here",
  "embedding": [0.1, 0.2, ...],
  "metadata": {},
  "created_at": "2024-01-01T00:00:00",
  "updated_at": "2024-01-01T00:00:00"
}
```

### Additional Endpoints

- `GET /` - Root endpoint
- `GET /health` - Health check
- `GET /docs` - Interactive API documentation (Swagger UI)
- `GET /redoc` - Alternative API documentation
- `GET /memory/list?limit=100&offset=0` - List memories with pagination

## Quick Start

### Using Docker Compose (Recommended)

1. Clone the repository and navigate to the project directory:
```bash
cd memory
```

2. Copy the environment file:
```bash
cp .env.example .env
```

3. Start the services:
```bash
docker-compose up -d
```

4. The API will be available at `http://localhost:8000`
5. API documentation at `http://localhost:8000/docs`

### Local Development

1. Create a virtual environment:
```bash
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
```

2. Install dependencies:
```bash
pip install -r requirements.txt
```

3. Set up PostgreSQL with pgvector extension:
```bash
# Using Docker
docker run -d \
  --name memory_db \
  -e POSTGRES_USER=postgres \
  -e POSTGRES_PASSWORD=postgres \
  -e POSTGRES_DB=memory_db \
  -p 5432:5432 \
  pgvector/pgvector:pg16
```

4. Copy and configure environment variables:
```bash
cp .env.example .env
# Edit .env with your database credentials
```

5. Run the application:
```bash
uvicorn app.main:app --reload --host 0.0.0.0 --port 8000
```

## Project Structure

```
memory/
├── app/
│   ├── __init__.py
│   ├── main.py          # FastAPI application
│   ├── config.py        # Configuration settings
│   ├── database.py      # Database connection and helper class
│   ├── models.py        # SQLAlchemy models
│   └── schemas.py       # Pydantic schemas
├── docker-compose.yml   # Docker Compose configuration
├── Dockerfile          # Docker image definition
├── requirements.txt    # Python dependencies
├── .env.example       # Example environment variables
└── README.md          # This file
```

## Database Helper Class

The `DatabaseHelper` class provides methods for memory operations:

- `add_memory()` - Add a new memory
- `get_memory()` - Get a memory by ID
- `get_memories()` - Get multiple memories with pagination
- `search_memories_by_embedding()` - Search memories by vector similarity
- `delete_memory()` - Delete a memory by ID
- `initialize_database()` - Initialize database tables and extensions

## Configuration

Configuration is managed through environment variables. See `.env.example` for all available options.

Key settings:
- `POSTGRES_*` - Database connection settings
- `DEBUG` - Enable debug mode
- `LOG_LEVEL` - Logging level (DEBUG, INFO, WARNING, ERROR)
- `DB_POOL_*` - Database connection pool settings

## Production Considerations

- Configure CORS origins appropriately
- Use strong database passwords
- Set up proper logging and monitoring
- Configure SSL/TLS for database connections
- Use environment-specific configuration files
- Set up database backups
- Implement rate limiting
- Add authentication/authorization as needed

## License

MIT
