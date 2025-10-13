import asyncio
import time
from fastapi import FastAPI, HTTPException, Depends, Query, Path, status, Request, APIRouter
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.routing import APIRoute
from pydantic import BaseModel, Field
from typing import List, Optional, Dict, Any, Union, Annotated, Callable
import uvicorn
import logging
import os

from backend.site_optimisation import get_sites, get_site_by_id, get_strategies, get_strategy, optimize_portfolios
from backend.site_optimisation.api.optimization_history_routes import (create_optimization_history_routes, OptimizationRunsResponse, 
    OptimizationRunSummary, OptimizationRunResponse, OptimizationRunDeleteResponse, ErrorResponse as HistoryErrorResponse)
from backend.site_optimisation.api.optimization_history import save_optimization_results
from backend.site_optimisation.models.optimization import OptimizationConstraints, PortfolioCandidate
from backend.site_optimisation.api.dependencies import get_pagination, rate_limiter, log_request, Pagination
from backend.site_optimisation.middleware import request_handler_middleware
from backend.site_optimisation.config import get_settings, configure_logging, settings
from backend.site_optimisation.utils.cache import cached, clear_cache_dependency, response_cache
from backend.db import initialize_database, check_database_connection

# Configure application logging
configure_logging()
logger = logging.getLogger(__name__)

# Initialize FastAPI app
app = FastAPI(
    title=settings.API_TITLE, 
    description=settings.API_DESCRIPTION,
    version=settings.API_VERSION,
    docs_url=f"{settings.API_PREFIX}/docs",
    redoc_url=f"{settings.API_PREFIX}/redoc",
    openapi_url=f"{settings.API_PREFIX}/openapi.json"
)

# Add middlewares
app.middleware("http")(request_handler_middleware)

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.get_cors_origins(),
    allow_credentials=True,
    allow_methods=["GET", "POST", "PUT", "DELETE", "OPTIONS", "HEAD"],
    allow_headers=["Authorization", "Content-Type", "X-Request-ID"],
    expose_headers=["X-Process-Time", "X-Request-ID"],
)

app.add_middleware(
    GZipMiddleware,
    minimum_size=1000,  # Only compress responses larger than 1KB
)

# Initialize application state for metrics
@app.on_event("startup")
async def startup_event():
    """Initialize app state on startup."""
    logger.info(f"Starting {settings.API_TITLE} v{settings.API_VERSION}")
    app.state.start_time = time.time()
    app.state.request_count = 0
    
    # Initialize the cache
    app.state.cache = response_cache
    
    # Initialize database tables using SQLAlchemy
    logger.info("Initializing database tables using SQLAlchemy...")
    db_initialized = initialize_database()
    if not db_initialized:
        logger.warning("Failed to initialize database tables. Some functionality may be limited.")
    else:
        logger.info("Database tables initialized successfully")
    
    # Log the availability of API documentation
    logger.info(f"API Documentation available at {settings.API_PREFIX}/docs and {settings.API_PREFIX}/redoc")

@app.on_event("shutdown")
async def shutdown_event():
    """Clean up resources on application shutdown."""
    logger.info(f"Shutting down {settings.API_TITLE}")
    uptime = time.time() - app.state.start_time
    logger.info(f"API server was up for {uptime:.2f} seconds")
    logger.info(f"Processed {app.state.request_count} requests")
    
    # Clear the cache
    if hasattr(app.state, "cache"):
        app.state.cache.clear()
        logger.info("Cache cleared on shutdown")

# Update request count for metrics
@app.middleware("http")
async def count_requests(request: Request, call_next):
    """Count requests for metrics."""
    if hasattr(app.state, "request_count"):
        app.state.request_count += 1
    response = await call_next(request)
    return response


# Response models
class BaseResponse(BaseModel):
    """Base response model with success status."""
    success: bool = True

class ErrorResponse(BaseModel):
    """Error response model."""
    success: bool = False
    error: str

# Request models
class OptimizationRequest(BaseModel):
    """Request model for optimization constraints."""
    max_cost_per_patient: Optional[float] = Field(55000, description="Maximum cost per patient in USD")
    max_timeline_months: Optional[float] = Field(28, description="Maximum timeline in months")
    min_diversity_score: Optional[float] = Field(0.15, description="Minimum diversity score (0-1)")
    max_quality_risk_percentile: Optional[float] = Field(25, description="Maximum quality risk percentile (0-100)")
    target_enrollment: Optional[int] = Field(590, description="Target patient enrollment")
    required_countries: Optional[List[str]] = Field(None, description="List of required countries")
    required_regions: Optional[List[str]] = Field(None, description="List of required regions")

# Response models for specific endpoints
class SiteResponse(BaseModel):
    """Response model for sites."""
    id: str
    name: str
    country: str
    region: str
    enrollment_capacity: Optional[int] = None
    coordinates: Optional[Dict[str, Any]] = None
    
    class Config:
        orm_mode = True

class PaginationInfo(BaseModel):
    """Pagination information."""
    total: int
    skip: int
    limit: int

class SitesResponse(BaseResponse):
    """Response model for sites list."""
    sites: List[SiteResponse]
    pagination: Optional[PaginationInfo] = None

class StrategyWeights(BaseModel):
    """Model for strategy weights."""
    timeline: float
    cost: float
    quality: float
    diversity: float

class StrategyResponse(BaseModel):
    """Response model for strategy."""
    name: str
    weights: StrategyWeights
    color: str

class StrategiesResponse(BaseResponse):
    """Response model for strategies list."""
    strategies: List[StrategyResponse]

class OptimizationMetrics(BaseModel):
    """Model for portfolio metrics."""
    projected_lpi: float
    cost_per_patient: float
    diversity_index: float
    risk_profile: float
    enrollment_capacity: int

class OptimizationScores(BaseModel):
    """Model for portfolio scores."""
    timeline: float
    cost: float
    quality: float
    diversity: float
    composite: float

class PortfolioResponse(BaseModel):
    """Model for portfolio response."""
    id: str
    name: str
    color: str
    metrics: OptimizationMetrics
    scores: OptimizationScores
    sites: List[SiteResponse]

class OptimizationResponse(BaseResponse):
    """Response model for optimization results."""
    portfolios: List[PortfolioResponse]
    message: Optional[str] = None

# Exception handlers
@app.exception_handler(RequestValidationError)
async def validation_exception_handler(request, exc):
    """Handle validation errors."""
    logger.error(f"Validation error: {exc}")
    return JSONResponse(
        status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
        content={"success": False, "error": str(exc)},
    )

@app.exception_handler(Exception)
async def general_exception_handler(request, exc):
    """Handle general exceptions."""
    logger.error(f"Unexpected error: {exc}", exc_info=True)
    return JSONResponse(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        content={"success": False, "error": "Internal server error"},
    )


# Create API routers for versioning
api_v1 = APIRouter(prefix=f"{settings.API_PREFIX}/v1", tags=["v1"])
api_latest = APIRouter(prefix=settings.API_PREFIX, tags=["v1"])  # Latest version is also available at /api/

# Add a direct debug endpoint to the API router
@api_latest.get("/debug-router", tags=["Debug"])
async def api_debug_endpoint():
    """Debug endpoint on the API router to test route registration."""
    logger.info("API router debug endpoint called")
    return {"status": "ok", "message": "API router debug endpoint working"}

# Enhanced inspection endpoint
@app.get("/inspect-all", tags=["Debug"])
async def inspect_all(request: Request):
    """Enhanced inspection endpoint that shows route details and optimization history data"""
    from backend.site_optimisation.api.optimization_history import get_all_optimization_runs
    
    # Get optimization runs directly
    try:
        runs = await get_all_optimization_runs()
        run_data = {
            "count": len(runs),
            "first_run": runs[0] if runs else None
        }
    except Exception as e:
        run_data = {
            "error": str(e)
        }
    
    # Get all routes
    routes = []
    for route in app.routes:
        if isinstance(route, APIRoute):
            routes.append({
                "path": route.path,
                "methods": list(route.methods),
                "name": route.name,
                "type": "direct"
            })
        elif hasattr(route, 'routes'):
            for subroute in route.routes:
                if isinstance(subroute, APIRoute):
                    routes.append({
                        "path": f"{route.prefix}{subroute.path}",
                        "methods": list(subroute.methods),
                        "name": subroute.name,
                        "type": "subroute"
                    })
    
    return {
        "request": {
            "url": str(request.url),
            "base_url": str(request.base_url),
            "path": request.url.path,
            "method": request.method
        },
        "api_prefix": settings.API_PREFIX,
        "optimization_runs": run_data,
        "routes": routes
    }

# Utility routes (non-versioned)
@app.get("/",
         response_model=Dict[str, Any],
         tags=["Info"])
async def root():
    """Root endpoint with API information."""
    return {
        "name": settings.API_TITLE,
        "version": settings.API_VERSION,
        "endpoints": [
            f"{settings.API_PREFIX}/sites",  # Latest version endpoints
            f"{settings.API_PREFIX}/strategies", 
            f"{settings.API_PREFIX}/optimize",
            f"{settings.API_PREFIX}/optimization/history",
            f"{settings.API_PREFIX}/v1/sites",  # Versioned endpoints
            f"{settings.API_PREFIX}/v1/strategies", 
            f"{settings.API_PREFIX}/v1/optimize",
            f"{settings.API_PREFIX}/v1/optimization/history"
        ],
        "docs_url": f"{settings.API_PREFIX}/docs",
        "redoc_url": f"{settings.API_PREFIX}/redoc"
    }

@app.get("/health",
         tags=["Health"],
         summary="Health Check",
         description="Check if the API is operational")
async def health_check():
    """Health check endpoint to verify the API is operational."""
    uptime = time.time() - app.state.start_time
    
    # Perform basic health checks
    health_status = "ok"
    services_status = {
        "api": "ok",
        "cache": "ok" if app.state.cache is not None else "error",
    }
    
    # Check database connection using SQLAlchemy
    services_status["database"] = "ok"
    db_connected = check_database_connection()
    if not db_connected:
        services_status["database"] = "error"
        health_status = "degraded"
    
    return {
        "status": health_status,
        "timestamp": int(time.time()),
        "version": settings.API_VERSION,
        "uptime": f"{uptime:.2f} seconds",
        "services": services_status,
        "environment": "development" if settings.DEBUG else "production",
        "database": {
            "url": settings.get_db_url().replace(settings.DB_PASSWORD, "*****"),  # Mask password
            "connected": db_connected
        }
    }

@app.get(f"{settings.API_PREFIX}/metrics",
         tags=["Monitoring"],
         summary="API Metrics",
         description="Get basic API usage metrics")
async def metrics():
    """Return basic metrics about the API usage."""
    # Return metrics from application state
    return {
        "uptime_seconds": int(time.time() - app.state.start_time),
        "total_requests": app.state.request_count,
        "status": "healthy",
        "timestamp": int(time.time()),
        "cache": {
            "size": app.state.cache.size,
            "ttl_seconds": app.state.cache.ttl_seconds
        }
    }

@app.get(f"{settings.API_PREFIX}/cache/clear",
         tags=["Monitoring"],
         summary="Clear API Cache",
         description="Clears the API response cache")
async def clear_cache(clear=Depends(clear_cache_dependency())):
    """Clear the API cache."""
    return clear()

# Define routes for v1 API (both at /api/v1/ and /api/ for latest version)

@api_v1.get("/sites", 
         response_model=SitesResponse,
         tags=["Sites"],
         summary="Get all sites",
         description="Returns all available clinical trial sites with pagination.")
@api_latest.get("/sites", 
         response_model=SitesResponse,
         tags=["Sites"],
         summary="Get all sites",
         description="Returns all available clinical trial sites with pagination.")
@cached()  # Add caching
async def api_get_sites(
    request: Request,
    pagination: Pagination = Depends(get_pagination),
    _: None = Depends(log_request),
    __: None = Depends(rate_limiter),
):
    """API endpoint to get all sites with pagination."""
    try:
        sites_data = get_sites()
        
        # Apply pagination
        total_sites = len(sites_data)
        paginated_sites = sites_data[pagination.skip:pagination.skip + pagination.limit]
        
        # Add pagination metadata to response
        response = {
            "success": True, 
            "sites": paginated_sites,
            "pagination": {
                "total": total_sites,
                "skip": pagination.skip,
                "limit": pagination.limit
            }
        }
        
        logger.info(f"Returning {len(paginated_sites)} sites (pagination: skip={pagination.skip}, limit={pagination.limit})")
        return response
    except Exception as e:
        logger.error(f"Error getting sites: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))

@api_v1.get("/sites/{site_id}", 
         response_model=Union[SiteResponse, ErrorResponse],
         tags=["Sites"],
         summary="Get site by ID",
         description="Returns a specific site by its ID.")
@api_latest.get("/sites/{site_id}", 
         response_model=Union[SiteResponse, ErrorResponse],
         tags=["Sites"],
         summary="Get site by ID",
         description="Returns a specific site by its ID.")
@cached()  # Add caching
async def api_get_site(
    request: Request,
    site_id: Annotated[str, Path(description="The ID of the site to retrieve")],
    _: None = Depends(log_request),
    __: None = Depends(rate_limiter),
):
    """API endpoint to get a specific site."""
    try:
        logger.info(f"Fetching site with ID: {site_id}")
        site = get_site_by_id(site_id)
        return site
    except ValueError as e:
        logger.warning(f"Site not found: {site_id}")
        raise HTTPException(status_code=404, detail=str(e))
    except Exception as e:
        logger.error(f"Error getting site {site_id}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))

@api_v1.get("/strategies", 
         response_model=StrategiesResponse,
         tags=["Strategies"],
         summary="Get all strategies",
         description="Returns all available optimization strategies.")
@api_latest.get("/strategies", 
         response_model=StrategiesResponse,
         tags=["Strategies"],
         summary="Get all strategies",
         description="Returns all available optimization strategies.")
@cached()  # Add caching
async def api_get_strategies(
    request: Request,
    _: None = Depends(log_request),
    __: None = Depends(rate_limiter),
):
    """API endpoint to get all optimization strategies."""
    try:
        logger.info("Retrieving all optimization strategies")
        strategies_data = get_strategies()
        return {"success": True, "strategies": strategies_data}
    except Exception as e:
        logger.error(f"Error getting strategies: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))

@api_v1.get("/strategies/{strategy_name}", 
         response_model=Union[StrategyResponse, ErrorResponse],
         tags=["Strategies"],
         summary="Get strategy by name",
         description="Returns a specific optimization strategy by name.")
@api_latest.get("/strategies/{strategy_name}", 
         response_model=Union[StrategyResponse, ErrorResponse],
         tags=["Strategies"],
         summary="Get strategy by name",
         description="Returns a specific optimization strategy by name.")
@cached()  # Add caching
async def api_get_strategy(
    request: Request,
    strategy_name: Annotated[str, Path(description="The name of the strategy to retrieve")],
    _: None = Depends(log_request),
    __: None = Depends(rate_limiter),
):
    """API endpoint to get a specific strategy."""
    try:
        logger.info(f"Fetching strategy with name: {strategy_name}")
        strategy = get_strategy(strategy_name)
        return strategy
    except ValueError as e:
        logger.warning(f"Strategy not found: {strategy_name}")
        raise HTTPException(status_code=404, detail=str(e))
    except Exception as e:
        logger.error(f"Error getting strategy {strategy_name}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))

@api_v1.post("/optimize", 
          response_model=OptimizationResponse,
          tags=["Optimization"],
          summary="Run optimization",
          description="Runs the portfolio optimization with the specified constraints.",
          status_code=status.HTTP_201_CREATED)
@api_latest.post("/optimize", 
          response_model=OptimizationResponse,
          tags=["Optimization"],
          summary="Run optimization",
          description="Runs the portfolio optimization with the specified constraints.",
          status_code=status.HTTP_201_CREATED)
async def api_optimize(
    request: OptimizationRequest,
    req: Request,  # For dependency injection
    _: None = Depends(log_request),
    __: None = Depends(rate_limiter),
):
    """API endpoint to run optimization with given constraints."""
    try:
        # Log the optimization request
        logger.info(f"Starting optimization with constraints: {request}")
        
        # Convert Pydantic model to dictionary
        constraints_data = request.model_dump()
        
        # Run optimizations asynchronously
        portfolios = await optimize_portfolios(constraints_data)
        
        if not portfolios:
            logger.warning("Optimization completed but no portfolios were found that meet the constraints")
            return JSONResponse(
                status_code=status.HTTP_200_OK,
                content={
                    "success": True,
                    "portfolios": [],
                    "message": "No portfolios found that meet the specified constraints. Try relaxing your constraints."
                }
            )
        
        # Save optimization results to database
        try:
            # Create constraints object from data
            constraints = OptimizationConstraints(**constraints_data)
            
            # Get optimization parameters from settings instead of hardcoding
            nsga_parameters = settings.get_optimization_config()
            
            # Convert API portfolios back to PortfolioCandidate objects
            # This step might need customization based on your actual models
            portfolio_objects = [PortfolioCandidate.model_validate(p) for p in portfolios]
            
            # Save to database
            await save_optimization_results(
                constraints=constraints,
                nsga_parameters=nsga_parameters,
                portfolios=portfolio_objects,
                description=f"Optimization with {len(portfolios)} portfolios"
            )
            
            logger.info("Optimization results saved to database")
        except Exception as e:
            # Log error but don't fail the API call
            logger.error(f"Failed to save optimization results: {e}", exc_info=True)
        
        logger.info(f"Optimization completed successfully with {len(portfolios)} portfolios")
        return {"success": True, "portfolios": portfolios}
    except ValueError as e:
        # Handle validation errors with 400 Bad Request
        logger.warning(f"Validation error in optimization request: {str(e)}")
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(e))
    except Exception as e:
        logger.error(f"Error running optimization: {e}", exc_info=True)
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=str(e))


# Include API routers
app.include_router(api_v1)
app.include_router(api_latest)

# Register optimization history routes (commented out as we're implementing directly below)
# create_optimization_history_routes(api_v1, api_latest)

# Direct implementation of optimization history endpoints
@app.get("/api/optimization/history", 
         tags=["Optimization History"],
         summary="Get optimization history",
         description="Returns all saved optimization runs.")
async def app_level_get_optimization_history():
    """Direct app-level endpoint for optimization history."""
    from backend.site_optimisation.api.optimization_history import get_all_optimization_runs
    try:
        runs = await get_all_optimization_runs()
        
        # Convert to summary format
        run_summaries = [
            {
                "id": run["id"],
                "session_id": run["session_id"],
                "run_date": run["run_date"],
                "description": run.get("description")
            }
            for run in runs
        ]
        
        return {"success": True, "runs": run_summaries}
    except Exception as e:
        logger.error(f"Error retrieving optimization history: {e}", exc_info=True)
        return {"success": False, "error": str(e)}

@app.get("/api/optimization/history/{run_id}", 
         tags=["Optimization History"],
         summary="Get optimization run details",
         description="Returns details of a specific optimization run.")
async def app_level_get_optimization_run_details(run_id: int):
    """Direct app-level endpoint for optimization run details."""
    from backend.site_optimisation.api.optimization_history import get_optimization_run
    try:
        run = await get_optimization_run(run_id)
        return {"success": True, "run": run}
    except ValueError as e:
        logger.warning(f"Optimization run not found: {run_id}")
        return {"success": False, "error": str(e)}
    except Exception as e:
        logger.error(f"Error retrieving optimization run {run_id}: {e}", exc_info=True)
        return {"success": False, "error": str(e)}

# We have moved these endpoints to direct app-level implementation
# The router-level endpoints have been removed to avoid conflicts

@api_latest.get("/optimization-history-test",
         tags=["Optimization History"],
         summary="Test optimization history endpoint",
         description="Test endpoint for optimization history.")
async def test_optimization_history(request: Request):
    """Test API endpoint for optimization history."""
    from backend.site_optimisation.api.optimization_history import get_all_optimization_runs
    runs = await get_all_optimization_runs()
    return {"success": True, "message": "Test endpoint working", "runs_count": len(runs)}

logger.info(f"Registered optimization history endpoints and test endpoint")

# Add a simple debug route directly to the app
@app.get("/debug")
async def debug_endpoint():
    """Debug endpoint to test direct route registration."""
    logger.info("Debug endpoint called")
    return {"status": "ok", "message": "Debug endpoint working"}

# Add direct app-level optimization history endpoint
@app.get("/optimization-history-app")
async def app_optimization_history():
    """Direct app-level optimization history endpoint."""
    try:
        from backend.site_optimisation.api.optimization_history import get_all_optimization_runs
        logger.info("App-level optimization history endpoint called")
        runs = await get_all_optimization_runs()
        return {"success": True, "runs_count": len(runs), "message": "App-level endpoint working"}
    except Exception as e:
        logger.error(f"Error in app-level optimization history endpoint: {e}")
        return {"success": False, "error": str(e)}
    
# Log all registered routes for debugging
for route in app.routes:
    if isinstance(route, APIRoute):
        logger.info(f"Registered route: {route.path} - {route.methods}")
    elif hasattr(route, 'routes'):
        for subroute in route.routes:
            if isinstance(subroute, APIRoute):
                logger.info(f"Registered subroute: {route.prefix}{subroute.path} - {subroute.methods}")

logger.info("API routers registered")
logger.info(f"Available API versions: v1 (latest)")

if __name__ == "__main__":
    # Run the FastAPI application using uvicorn
    logger.info(f"Starting server on {settings.HOST}:{settings.PORT}")
    uvicorn.run(
        "backend.app:app", 
        host=settings.HOST, 
        port=settings.PORT, 
        reload=settings.DEBUG,
        log_level=settings.LOG_LEVEL.lower()
    )
