"""
Database service module for the Site360AI application.
"""
import logging
from typing import Generator, Any, Dict, List, Optional
from functools import wraps
from contextlib import contextmanager
from fastapi import Depends
from sqlalchemy.orm import Session

from backend.db.sqlalchemy_models import (
    get_db_session,
    create_all_tables,
    OptimizationRun,
    OptimizationStrategy,
    OptimizationSite,
    Site
)

logger = logging.getLogger(__name__)

# FastAPI dependency for database session
def get_db() -> Generator[Session, None, None]:
    """
    FastAPI dependency that provides a SQLAlchemy session.
    Usage in FastAPI endpoints:
    
    ```
    @app.get("/example")
    def example_endpoint(db: Session = Depends(get_db)):
        # Use db session here
        pass
    ```
    """
    return next(get_db_session())


@contextmanager
def db_session_context():
    """
    Context manager for database sessions.
    Usage:
    
    ```
    with db_session_context() as session:
        # Use session here
        pass
    ```
    """
    session_generator = get_db_session()
    session = next(session_generator)
    try:
        yield session
    finally:
        try:
            next(session_generator, None)
        except StopIteration:
            pass


def with_db_session(func):
    """
    Decorator to provide a database session to a function.
    Usage:
    
    ```
    @with_db_session
    def example_function(session, *args, **kwargs):
        # Use session here
        pass
    ```
    """
    @wraps(func)
    def wrapper(*args, **kwargs):
        with db_session_context() as session:
            return func(session, *args, **kwargs)
    return wrapper


def initialize_database():
    """Initialize the database by creating all tables."""
    try:
        logger.info("Creating database tables...")
        create_all_tables()
        logger.info("Database tables created successfully")
        return True
    except Exception as e:
        logger.error(f"Error creating database tables: {e}")
        return False


def check_database_connection() -> bool:
    """
    Check if the database connection is working.
    
    Returns:
        True if the connection is working, False otherwise
    """
    try:
        with db_session_context() as session:
            # Try a simple query
            session.execute("SELECT 1")
        return True
    except Exception as e:
        logger.error(f"Database connection error: {e}")
        return False
