# Site360AI Backend

This is the backend component of the Site360AI Portfolio Optimizer for clinical trial site selection. It provides a FastAPI-based RESTful API for site optimization operations.

## Features

- **RESTful API**: Modern API design with standardized responses
- **API Versioning**: Support for multiple API versions with backward compatibility
- **Interactive Documentation**: Auto-generated with Swagger UI and ReDoc
- **Request Validation**: Data validation using Pydantic models
- **Response Caching**: In-memory caching for improved performance
- **Pagination**: Support for paginated data retrieval with metadata
- **Rate Limiting**: Protection against excessive requests
- **Comprehensive Logging**: Detailed request and error logging
- **Metrics & Monitoring**: Application metrics and monitoring endpoints
- **Health Checks**: Endpoints for system health verification
- **Configuration Management**: Centralized settings via environment variables

## Architecture

The backend is structured as a modular Python package with the following components:

- **API Layer**: REST endpoints for client communication
- **Core Services**: Business logic for optimization strategies and portfolio selection
- **Models**: Pydantic data models for validation and serialization
- **Optimization**: Genetic algorithm implementation using pymoo
- **Utilities**: Database access and configuration management

## Directory Structure

```
backend/
├── api/                # API endpoints
│   ├── __init__.py
│   ├── optimization.py
│   ├── sites.py
│   └── strategies.py
├── core/               # Core business logic
│   ├── __init__.py
│   ├── portfolio_service.py
│   └── strategies.py
├── db/                 # Database models and migrations
│   └── __init__.py
├── models/             # Data models
│   ├── __init__.py
│   ├── base.py
│   ├── optimization.py
│   └── site.py
├── optimization/       # Optimization algorithms
│   ├── __init__.py
│   ├── optimizer.py
│   └── problem.py
├── utils/              # Utility functions
│   ├── __init__.py
│   ├── config.py
│   └── db.py
├── .env.example        # Example environment variables
├── README.md           # This file
├── app.py              # FastAPI application entry point
```

## Prerequisites

- Python 3.8+
- PostgreSQL database
- Required Python packages (see dependencies section)

## Dependencies

The backend requires the following Python packages:

```python
# Backend Dependencies
fastapi>=0.95.0
uvicorn>=0.22.0
pydantic>=2.0.0
pymoo>=0.6.0
psycopg2-binary>=2.9.5
python-dotenv>=1.0.0
numpy>=1.24.0
asyncio>=3.4.3
```

You can install these dependencies using pip:

```bash
# Install backend dependencies (from the backend directory)
pip install fastapi uvicorn pydantic pymoo psycopg2-binary python-dotenv numpy asyncio
```

## Configuration

The application uses environment variables for configuration. Create a `.env` file in the backend directory based on the `.env.example` template. 

Key configuration options:

```
# Database Connection
DB_NAME=site360ai
DB_USER=postgres
DB_PASSWORD=yourpassword
DB_HOST=localhost
DB_PORT=5432

# Optimization Parameters
SEED=1
POP_SIZE=100
MUTATION_PROB=0.01
N_GEN=40

# Server Configuration
PORT=8000
HOST=0.0.0.0
DEBUG=True
```

## API Endpoints

The backend provides the following RESTful API endpoints:

### Sites Endpoints
- **GET /api/sites**: List all available clinical trial sites with pagination support
- **GET /api/sites/{site_id}**: Get a specific site by ID

### Strategies Endpoints
- **GET /api/strategies**: List all optimization strategies
- **GET /api/strategies/{strategy_name}**: Get a specific strategy by name

### Optimization Endpoints
- **POST /api/optimize**: Run optimization with specified constraints

### API Documentation
- **GET /api/docs**: Interactive Swagger UI documentation
- **GET /api/redoc**: ReDoc documentation interface
- **GET /api/openapi.json**: OpenAPI schema

### Monitoring & Health
- **GET /health**: Health check endpoint
- **GET /api/metrics**: Basic API usage metrics
- **GET /api/cache/clear**: Clear the response cache

### API Versioning
The API supports versioning to maintain backward compatibility:
- All current endpoints are available at both `/api/v1/...` and `/api/...` (latest)
- Future versions will be available at `/api/v{n}/...`

All endpoints return standardized JSON responses with a `success` field indicating the request status. Error responses include detailed information about the issue.

### Authentication & Security

The API implements rate limiting to prevent abuse. In a production environment, you should implement proper authentication and authorization mechanisms.

## Running the Backend

To run the backend server:

```bash
# From the root directory
python -m backend.app
```

The server will start on the configured host and port (default: http://0.0.0.0:8000).

### API Documentation

Once the server is running, you can access:
- Interactive Swagger UI: http://localhost:8000/api/docs
- ReDoc interface: http://localhost:8000/api/redoc
- OpenAPI schema: http://localhost:8000/api/openapi.json

## Development

For development purposes, the server runs with auto-reload enabled when `DEBUG=True`.

### Unit Testing

The API includes comprehensive unit tests using pytest. The tests cover all endpoints and functionality:

- Health and metrics endpoints
- Sites API with pagination and individual site retrieval
- Strategies API with strategy listing and individual strategy retrieval
- Optimization functionality
- API versioning
- Response caching

#### Running the Tests

To run the tests:

```bash
# Make sure pytest and pytest-cov are installed
pip install pytest pytest-cov

# Run from the backend directory
chmod +x run_tests.sh
./run_tests.sh
```

Or manually with:

```bash
python -m pytest -v tests/
```

### Testing the API

You can test the API using curl:

```bash
# Health check
curl http://localhost:8000/health

# Get API metrics
curl http://localhost:8000/api/metrics

# Get all sites (latest version)
curl http://localhost:8000/api/sites

# Get all sites (v1 - explicitly versioned)
curl http://localhost:8000/api/v1/sites

# Get all sites with pagination
curl http://localhost:8000/api/sites?skip=0&limit=10

# Get a specific site
curl http://localhost:8000/api/sites/SITE_ID

# Get all strategies
curl http://localhost:8000/api/strategies

# Get a specific strategy
curl http://localhost:8000/api/strategies/STRATEGY_NAME

# Run optimization
curl -X POST http://localhost:8000/api/optimize \
  -H "Content-Type: application/json" \
  -d '{"max_cost_per_patient": 55000, "target_enrollment": 500}'

# Clear the response cache
curl http://localhost:8000/api/cache/clear
```
