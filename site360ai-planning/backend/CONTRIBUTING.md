# Contributing to Site360AI Backend

This guide explains how to set up a development environment for working on the Site360AI backend API.

## Development Environment Setup

### Prerequisites

- Python 3.8+
- pip
- virtualenv (recommended)

### Setting Up a Development Environment

1. Create a virtual environment:

```bash
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
```

2. Install dependencies:

```bash
# Core dependencies
pip install fastapi uvicorn pydantic python-dotenv

# For development and testing
pip install pytest pytest-cov httpx black isort flake8
```

### Core Dependencies

- **FastAPI**: Modern web framework for building APIs
- **Uvicorn**: ASGI server for running FastAPI
- **Pydantic**: Data validation and settings management
- **Python-dotenv**: Environment variable management

### Development Dependencies

- **pytest**: Testing framework
- **pytest-cov**: Test coverage reporting
- **httpx**: HTTP client for testing FastAPI applications
- **black**: Code formatter
- **isort**: Import sorter
- **flake8**: Code linter

## Development Workflow

### Running the Development Server

```bash
# From the backend directory
python -m backend.app
```

### Code Formatting

Format your code before committing:

```bash
# Format Python code
black backend/

# Sort imports
isort backend/

# Lint code
flake8 backend/
```

### Running Tests

```bash
# Run all tests
python -m pytest

# Run tests with coverage report
python -m pytest --cov=backend

# Run specific test file
python -m pytest tests/test_api.py
```

### Creating a New Endpoint

1. Define models in appropriate files under `backend/site_optimisation/models/`
2. Add service logic in `backend/site_optimisation/core/`
3. Create API function in appropriate file under `backend/site_optimisation/api/`
4. Add route to the appropriate router in `backend/app.py`
5. Add tests for the new endpoint in `backend/tests/`

## API Structure

### Versioning

The API is versioned using URL prefixes:
- `/api/v1/...` - Explicit version 1
- `/api/...` - Latest version (currently same as v1)

### Response Format

All API responses follow a consistent format:

```json
{
  "success": true,
  "data": { ... }
}
```

Or for errors:

```json
{
  "success": false,
  "error": "Error message"
}
```

## Commits and Pull Requests

1. Make sure tests pass before submitting a PR
2. Include test coverage for new features
3. Update documentation as needed
4. Follow the existing code style
