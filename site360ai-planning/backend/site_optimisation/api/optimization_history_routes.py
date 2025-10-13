"""
API routes for optimization history management.
"""
from typing import List, Dict, Any, Optional, Union
from fastapi import APIRouter, HTTPException, Depends, Path, Query, Request, status
import logging

from backend.site_optimisation.models.optimization import OptimizationConstraints
from backend.site_optimisation.api.dependencies import log_request, rate_limiter
from backend.site_optimisation.api.optimization import format_portfolio_for_api
from backend.site_optimisation.utils.cache import cached
from backend.site_optimisation.api.optimization_history import (
    get_all_optimization_runs,
    get_optimization_run,
    save_optimization_results,
    remove_optimization_run
)

# Configure logger
logger = logging.getLogger(__name__)

# Define models for API responses
from pydantic import BaseModel

class BaseResponse(BaseModel):
    """Base response model with success status."""
    success: bool = True

class OptimizationRunSummary(BaseModel):
    """Summary information about an optimization run."""
    id: int
    session_id: str
    run_date: str
    description: Optional[str] = None

class OptimizationRunsResponse(BaseResponse):
    """Response model for list of optimization runs."""
    runs: List[OptimizationRunSummary]

class StrategyDetails(BaseModel):
    """Details of an optimization strategy."""
    id: int
    strategy_name: str
    weights: Dict[str, float]
    color: str
    metrics: Dict[str, Any]
    scores: Dict[str, Any]
    sites: List[Dict[str, Any]]

class OptimizationRunDetails(OptimizationRunSummary):
    """Detailed information about an optimization run."""
    constraints: Dict[str, Any]
    nsga_parameters: Dict[str, Any]
    strategies: List[StrategyDetails]

class OptimizationRunResponse(BaseResponse):
    """Response model for a single optimization run."""
    run: OptimizationRunDetails

class OptimizationRunCreateResponse(BaseResponse):
    """Response model for creating an optimization run."""
    id: int
    session_id: str

class OptimizationRunDeleteResponse(BaseResponse):
    """Response model for deleting an optimization run."""
    id: int

class ErrorResponse(BaseModel):
    """Error response model."""
    success: bool = False
    error: str

# Helper functions for optimization history routes
async def _get_optimization_history(request: Request):
    """Shared implementation for getting optimization history."""
    try:
        logger.info("Retrieving all optimization runs")
        runs = await get_all_optimization_runs()
        
        # Convert to summary format
        run_summaries = [
            OptimizationRunSummary(
                id=run["id"],
                session_id=run["session_id"],
                run_date=run["run_date"],
                description=run.get("description")
            )
            for run in runs
        ]
        
        return {"success": True, "runs": run_summaries}
    except Exception as e:
        logger.error(f"Error retrieving optimization history: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))

async def _get_optimization_run_details(request: Request, run_id: int):
    """Shared implementation for getting optimization run details."""
    try:
        logger.info(f"Retrieving details for optimization run {run_id}")
        run = await get_optimization_run(run_id)
        
        return {"success": True, "run": run}
    except ValueError as e:
        logger.warning(f"Optimization run not found: {run_id}")
        raise HTTPException(status_code=404, detail=str(e))
    except Exception as e:
        logger.error(f"Error retrieving optimization run {run_id}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))

async def _delete_optimization_run(request: Request, run_id: int):
    """Shared implementation for deleting an optimization run."""
    try:
        logger.info(f"Deleting optimization run {run_id}")
        result = await remove_optimization_run(run_id)
        
        if result["success"]:
            return {"success": True, "id": run_id}
        else:
            logger.warning(f"Failed to delete optimization run {run_id}")
            raise HTTPException(status_code=404, detail=f"Optimization run {run_id} could not be deleted")
    except ValueError as e:
        logger.warning(f"Error deleting optimization run: {e}")
        raise HTTPException(status_code=404, detail=str(e))
    except Exception as e:
        logger.error(f"Error deleting optimization run {run_id}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))

# Function to create and register optimization history routes
def create_optimization_history_routes(api_v1: APIRouter, api_latest: APIRouter):
    """
    Create and register API routes for optimization history.
    
    Args:
        api_v1: Router for v1 API endpoints
        api_latest: Router for latest API endpoints
    """
    
    # Define v1 route handlers with absolute paths
    @api_v1.get("/optimization-history", 
             response_model=OptimizationRunsResponse,
             tags=["Optimization History"],
             summary="Get optimization history",
             description="Returns all saved optimization runs.")
    async def api_get_optimization_history_v1(
        request: Request,
        _: None = Depends(log_request),
        __: None = Depends(rate_limiter),
    ):
        """API endpoint to get all optimization runs (v1)."""
        return await _get_optimization_history(request)
    
    @api_v1.get("/optimization-history/{run_id}", 
             response_model=Union[OptimizationRunResponse, ErrorResponse],
             tags=["Optimization History"],
             summary="Get optimization run details",
             description="Returns details of a specific optimization run.")
    async def api_get_optimization_run_details_v1(
        request: Request,
        run_id: int = Path(..., description="The ID of the optimization run to retrieve"),
        _: None = Depends(log_request),
        __: None = Depends(rate_limiter),
    ):
        """API endpoint to get details of a specific optimization run (v1)."""
        return await _get_optimization_run_details(request, run_id)
    
    @api_v1.delete("/optimization-history/{run_id}", 
                response_model=Union[OptimizationRunDeleteResponse, ErrorResponse],
                tags=["Optimization History"],
                summary="Delete optimization run",
                description="Deletes a specific optimization run and its related data.")
    async def api_delete_optimization_run_v1(
        request: Request,
        run_id: int = Path(..., description="The ID of the optimization run to delete"),
        _: None = Depends(log_request),
        __: None = Depends(rate_limiter),
    ):
        """API endpoint to delete an optimization run (v1)."""
        return await _delete_optimization_run(request, run_id)
    
    # Define latest API routes (with caching)
    @api_latest.get("/optimization-history", 
             response_model=OptimizationRunsResponse,
             tags=["Optimization History"],
             summary="Get optimization history",
             description="Returns all saved optimization runs.")
    @cached()  # Add caching
    async def api_get_optimization_history(
        request: Request,
        _: None = Depends(log_request),
        __: None = Depends(rate_limiter),
    ):
        """API endpoint to get all optimization runs."""
        return await _get_optimization_history(request)
    
    @api_latest.get("/optimization-history/{run_id}", 
             response_model=Union[OptimizationRunResponse, ErrorResponse],
             tags=["Optimization History"],
             summary="Get optimization run details",
             description="Returns details of a specific optimization run.")
    @cached()  # Add caching
    async def api_get_optimization_run_details(
        request: Request,
        run_id: int = Path(..., description="The ID of the optimization run to retrieve"),
        _: None = Depends(log_request),
        __: None = Depends(rate_limiter),
    ):
        """API endpoint to get details of a specific optimization run."""
        return await _get_optimization_run_details(request, run_id)
    
    @api_latest.delete("/optimization-history/{run_id}", 
                response_model=Union[OptimizationRunDeleteResponse, ErrorResponse],
                tags=["Optimization History"],
                summary="Delete optimization run",
                description="Deletes a specific optimization run and its related data.")
    async def api_delete_optimization_run(
        request: Request,
        run_id: int = Path(..., description="The ID of the optimization run to delete"),
        _: None = Depends(log_request),
        __: None = Depends(rate_limiter),
    ):
        """API endpoint to delete an optimization run."""
        return await _delete_optimization_run(request, run_id)
    
    # Log registration
    logger.info("Registered optimization history endpoints using direct decorators")
    
    # Return handlers for reference
    return {
        "get_history": api_get_optimization_history,
        "get_run_details": api_get_optimization_run_details,
        "delete_run": api_delete_optimization_run
    }
