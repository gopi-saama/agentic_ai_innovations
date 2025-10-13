"""
Simple in-memory cache implementation for API responses.

For production, consider using Redis or another distributed cache system.
"""
from typing import Dict, Any, Optional, Callable, TypeVar, Generic
import time
import logging
import functools
import inspect
from fastapi import Response, Request, Depends

from backend.site_optimisation.config import get_settings, settings

# Configure logger
logger = logging.getLogger(__name__)

# Type variable for generic cache implementation
T = TypeVar('T')

class SimpleCache(Generic[T]):
    """A simple in-memory cache for API responses."""
    
    def __init__(self, ttl_seconds: int = 300):
        """
        Initialize a new cache with the specified TTL.
        
        Args:
            ttl_seconds: Time-to-live in seconds (default: 5 minutes)
        """
        self.ttl_seconds = ttl_seconds
        self.cache: Dict[str, Dict[str, Any]] = {}
        logger.info(f"Initialized cache with TTL of {ttl_seconds} seconds")
    
    def get(self, key: str) -> Optional[T]:
        """
        Get a value from the cache.
        
        Args:
            key: Cache key
            
        Returns:
            The cached value if it exists and hasn't expired, None otherwise
        """
        if key not in self.cache:
            return None
            
        entry = self.cache[key]
        
        if time.time() > entry["expiry"]:
            # Entry has expired
            del self.cache[key]
            logger.debug(f"Cache entry '{key}' has expired")
            return None
            
        logger.debug(f"Cache hit for '{key}'")
        return entry["value"]
    
    def set(self, key: str, value: T, ttl_override: Optional[int] = None) -> None:
        """
        Set a value in the cache.
        
        Args:
            key: Cache key
            value: Value to cache
            ttl_override: Optional override for TTL in seconds
        """
        ttl = ttl_override or self.ttl_seconds
        self.cache[key] = {
            "value": value,
            "expiry": time.time() + ttl
        }
        logger.debug(f"Cached value for '{key}' with TTL {ttl}s")
    
    def invalidate(self, key: str) -> None:
        """
        Invalidate a cache entry.
        
        Args:
            key: Cache key to invalidate
        """
        if key in self.cache:
            del self.cache[key]
            logger.debug(f"Invalidated cache entry '{key}'")
    
    def clear(self) -> None:
        """Clear all cache entries."""
        self.cache.clear()
        logger.info("Cache cleared")
        
    @property
    def size(self) -> int:
        """Get the current cache size."""
        return len(self.cache)
        
    def get_stats(self) -> Dict[str, Any]:
        """Get cache statistics."""
        return {
            "size": self.size,
            "ttl_seconds": self.ttl_seconds,
            "keys": list(self.cache.keys())
        }


# Create a global cache instance
response_cache = SimpleCache(ttl_seconds=settings.CACHE_TIMEOUT)


def cached(ttl_override: Optional[int] = None):
    """
    Decorator for caching API responses.
    
    Args:
        ttl_override: Optional override for TTL in seconds
        
    Returns:
        Decorated function
    """
    def decorator(func):
        @functools.wraps(func)
        async def wrapper(*args, **kwargs):
            # Extract request from kwargs
            request = next((kwargs[k] for k in kwargs if isinstance(kwargs[k], Request)), None)
            if not request:
                # If request is not in kwargs, look in args
                request = next((a for a in args if isinstance(a, Request)), None)
            
            if not request:
                logger.warning(f"Cannot cache {func.__name__}: Request object not found in arguments")
                return await func(*args, **kwargs)
            
            # Generate cache key from request method, path and query parameters
            cache_key = f"{request.method}:{request.url.path}:{str(request.query_params)}"
            
            # Check if we have a cached response
            cached_response = response_cache.get(cache_key)
            if cached_response:
                # Return the cached response with a header indicating it's from cache
                if isinstance(cached_response, Response):
                    cached_response.headers["X-Cache"] = "HIT"
                    return cached_response
                else:
                    response = cached_response
                    if isinstance(response, dict):
                        response["cached"] = True
                    return response
            
            # No cache hit, execute the original function
            response = await func(*args, **kwargs)
            
            # Cache the response
            response_cache.set(cache_key, response, ttl_override)
            
            # Add header to indicate cache status
            if isinstance(response, Response):
                response.headers["X-Cache"] = "MISS"
            
            return response
        
        return wrapper
    
    return decorator


def clear_cache_dependency():
    """Dependency that provides a function to clear the cache."""
    def clear():
        response_cache.clear()
        return {"success": True, "message": "Cache cleared"}
    
    return clear
