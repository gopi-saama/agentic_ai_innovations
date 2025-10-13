"""
Database connection module for the Site360AI application.
"""
import psycopg2
from psycopg2.extras import RealDictCursor
from backend.site_optimisation.config import settings
import logging

logger = logging.getLogger(__name__)

def get_db_connection(cursor_factory=None):
    """
    Create and return a connection to the PostgreSQL database
    
    Args:
        cursor_factory: Optional cursor factory to use (e.g., RealDictCursor)
        
    Returns:
        Connection to the PostgreSQL database
    """
    try:
        # Get connection parameters directly from settings
        conn_params = {
            "dbname": settings.DB_NAME,
            "user": settings.DB_USER,
            "password": settings.DB_PASSWORD,
            "host": settings.DB_HOST,
            "port": settings.DB_PORT
        }
        
        if cursor_factory:
            conn = psycopg2.connect(**conn_params, cursor_factory=cursor_factory)
        else:
            conn = psycopg2.connect(**conn_params)
            
        return conn
    except Exception as e:
        logger.error(f"Database connection error: {str(e)}")
        raise
