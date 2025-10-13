#!/bin/bash
# Run tests for the Site360AI API

# Set Python path to include the project root
export PYTHONPATH=$PYTHONPATH:$(pwd)

# Set environment variables for testing
export DEBUG=True
export LOG_LEVEL=DEBUG

# Run pytest with coverage
python -m pytest -v --cov=backend --cov-report=term-missing tests/

echo "Tests completed."
