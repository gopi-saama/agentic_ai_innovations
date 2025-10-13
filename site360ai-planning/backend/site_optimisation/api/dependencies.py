"""
API dependencies for FastAPI endpoints.
"""
from fastapi import Depends, HTTPException, Request, status
from typing import List, Optional, Dict, Any, Generator
import time
import logging
from pydantic import BaseModel
from sqlalchemy.orm import Session

from backend.site_optimisation.config import get_settings, settings
from backend.db import get_db

# Configure logger
logger = logging.getLogger(__name__)

# Store for rate limiting (in production, use Redis or another distributed cache)
rate_limit_store: Dict[str, Dict[str, Any]] = {}

class Pagination(BaseModel):
    """Pagination parameters model."""
    skip: int = 0
    limit: int = 100
    
    def __init__(self, skip: int = 0, limit: int = 100):
        """Initialize pagination parameters with validation."""
        if skip < 0:
            skip = 0
        if limit <= 0:
            limit = 100
        if limit > 1000:
            limit = 1000
        super().__init__(skip=skip, limit=limit)

def get_pagination(skip: int = 0, limit: int = 100) -> Pagination:
    """Dependency for pagination parameters."""
    return Pagination(skip=skip, limit=limit)

async def rate_limiter(
    request: Request,
    max_requests: Optional[int] = None,
    window_seconds: Optional[int] = None,
    settings=Depends(get_settings),
) -> None:
    """
    Rate limiter dependency.
    
    Args:
        request: The incoming request
        max_requests: Maximum number of requests per window (override config)
        window_seconds: Time window in seconds (override config)
        settings: Application settings
    
    Raises:
        HTTPException: If the rate limit is exceeded
    """
    from fastapi import HTTPException, status
    
    # Use values from settings if not provided
    max_requests = max_requests or settings.RATE_LIMIT_MAX_REQUESTS
    window_seconds = window_seconds or settings.RATE_LIMIT_WINDOW_SECONDS
    
    client_ip = request.client.host if request.client else "unknown"
    current_time = time.time()
    
    # Clean up expired entries (in production, this should be handled separately)
    expired_ips = []
    for ip, data in rate_limit_store.items():
        if current_time - data["start_time"] > window_seconds:
            expired_ips.append(ip)
    
    for ip in expired_ips:
        del rate_limit_store[ip]
    
    # Check current IP
    if client_ip in rate_limit_store:
        data = rate_limit_store[client_ip]
        if current_time - data["start_time"] > window_seconds:
            # Reset if window has passed
            rate_limit_store[client_ip] = {
                "count": 1,
                "start_time": current_time
            }
        else:
            # Increment count if within window
            data["count"] += 1
            if data["count"] > max_requests:
                logger.warning(f"Rate limit exceeded for IP: {client_ip}, limit={max_requests}, window={window_seconds}s")
                raise HTTPException(
                    status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                    detail=f"Rate limit exceeded: {max_requests} requests per {window_seconds} seconds. Please try again later."
                )
    else:
        # First request from this IP
        rate_limit_store[client_ip] = {
            "count": 1,
            "start_time": current_time
        }
    
async def log_request(request: Request) -> None:
    """
    Dependency for request logging.
    
    Args:
        request: The incoming request
    """
    logger.info(f"{request.method} {request.url.path} requested by {request.client.host if request.client else 'unknown'}")

def db_dependency() -> Generator[Session, None, None]:
    """
    Dependency for database session with SQLAlchemy.
    
    Usage:
    ```
    @app.get("/endpoint")
    def my_endpoint(db: Session = Depends(db_dependency)):
        # Use db here
        pass
    ```
    
    Returns:
        SQLAlchemy session
    """
    return get_db()
