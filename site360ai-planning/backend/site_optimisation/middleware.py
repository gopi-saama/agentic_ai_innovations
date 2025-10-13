"""
Middleware for the FastAPI application.
"""
import time
from fastapi import Request, Response
import logging
from typing import Callable

# Configure logger
logger = logging.getLogger(__name__)

async def request_handler_middleware(request: Request, call_next: Callable) -> Response:
    """
    Middleware for request handling, including timing and logging.
    
    Args:
        request: The incoming request
        call_next: The next middleware or route handler
        
    Returns:
        The response from the next handler
    """
    start_time = time.time()
    
    # Add request ID to the request state
    request_id = request.headers.get("X-Request-ID", f"{time.time()}")
    request.state.request_id = request_id
    
    # Process the request
    try:
        response = await call_next(request)
        
        # Calculate request processing time
        process_time = time.time() - start_time
        response.headers["X-Process-Time"] = f"{process_time:.6f}"
        response.headers["X-Request-ID"] = request_id
        
        # Log the request details
        logger.info(
            f"Request: {request.method} {request.url.path} | "
            f"Status: {response.status_code} | "
            f"Process Time: {process_time:.6f}s | "
            f"Client: {request.client.host if request.client else 'unknown'} | "
            f"Request ID: {request_id}"
        )
        
        return response
    except Exception as e:
        # Log any uncaught exceptions
        logger.error(
            f"Uncaught exception in request {request_id}: {str(e)}",
            exc_info=True
        )
        raise
