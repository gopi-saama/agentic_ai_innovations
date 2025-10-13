#!/bin/bash
# Script to install dependencies using uv

echo "Installing dependencies using uv..."

# Install all dependencies from setup.py
uv pip install -e .

# Alternatively, install packages individually
# uv pip install fastapi uvicorn pydantic psycopg2-binary python-dotenv pymoo numpy pydantic-settings

echo "Dependencies installed successfully!"
