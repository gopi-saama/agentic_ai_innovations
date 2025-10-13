"""
API functions for optimization history management.
"""
from typing import List, Dict, Any, Optional
import logging
import uuid

from backend.db.optimization import (
    get_optimization_runs,
    get_optimization_run_details,
    save_optimization_run,
    delete_optimization_run
)
from backend.site_optimisation.models.optimization import OptimizationConstraints, PortfolioCandidate
from backend.site_optimisation.api.optimization import format_portfolio_for_api

# Configure logger
logger = logging.getLogger(__name__)


async def get_all_optimization_runs() -> List[Dict[str, Any]]:
    """
    API function to retrieve all optimization runs.
    
    Returns:
        List of optimization run data
        
    Raises:
        Exception: If there's an error retrieving the runs
    """
    try:
        logger.info("Retrieving all optimization runs")
        runs = get_optimization_runs()
        
        if not runs:
            logger.info("No optimization runs found")
            return []
            
        # Runs are already in JSON-serializable format
        logger.info(f"Successfully retrieved {len(runs)} optimization runs")
        return runs
    except Exception as e:
        logger.error(f"Error retrieving optimization runs: {str(e)}", exc_info=True)
        raise


async def get_optimization_run(run_id: int) -> Dict[str, Any]:
    """
    API function to retrieve details for a specific optimization run.
    
    Args:
        run_id: ID of the optimization run
        
    Returns:
        Dictionary with run details including strategies and sites
        
    Raises:
        ValueError: If the run is not found
        Exception: For other errors
    """
    try:
        if not isinstance(run_id, int) or run_id <= 0:
            raise ValueError("Invalid run ID provided")
            
        logger.info(f"Retrieving optimization run with ID: {run_id}")
        run = get_optimization_run_details(run_id)
        
        if not run:
            logger.warning(f"Optimization run with ID {run_id} not found")
            raise ValueError(f"Optimization run with ID {run_id} not found")
            
        logger.info(f"Successfully retrieved optimization run {run_id}")
        return run
    except ValueError:
        # Re-raise ValueError for not found errors
        raise
    except Exception as e:
        logger.error(f"Error retrieving optimization run {run_id}: {str(e)}", exc_info=True)
        raise


async def save_optimization_results(
    constraints: OptimizationConstraints,
    nsga_parameters: Dict[str, Any],
    portfolios: List[PortfolioCandidate],
    description: str = None
) -> Dict[str, Any]:
    """
    API function to save optimization results to the database.
    
    Args:
        constraints: Optimization constraints used
        nsga_parameters: NSGA algorithm parameters
        portfolios: List of portfolio candidates
        description: Optional description of the run
        
    Returns:
        Dictionary with run ID and session ID
        
    Raises:
        Exception: If there's an error saving the data
    """
    try:
        session_id = str(uuid.uuid4())
        logger.info(f"Saving optimization results with session ID: {session_id}")
        
        run_id = save_optimization_run(
            session_id=session_id,
            constraints=constraints,
            nsga_parameters=nsga_parameters,
            portfolios=portfolios,
            description=description
        )
        
        logger.info(f"Successfully saved optimization run with ID: {run_id}")
        
        return {
            "id": run_id,
            "session_id": session_id
        }
    except Exception as e:
        logger.error(f"Error saving optimization results: {str(e)}", exc_info=True)
        raise


async def remove_optimization_run(run_id: int) -> Dict[str, bool]:
    """
    API function to delete an optimization run.
    
    Args:
        run_id: ID of the optimization run to delete
        
    Returns:
        Dictionary with success status
        
    Raises:
        ValueError: If the run is not found or cannot be deleted
        Exception: For other errors
    """
    try:
        if not isinstance(run_id, int) or run_id <= 0:
            raise ValueError("Invalid run ID provided")
            
        logger.info(f"Deleting optimization run with ID: {run_id}")
        success = delete_optimization_run(run_id)
        
        if not success:
            logger.warning(f"Failed to delete optimization run with ID {run_id}")
            raise ValueError(f"Optimization run with ID {run_id} could not be deleted")
            
        logger.info(f"Successfully deleted optimization run {run_id}")
        return {"success": True}
    except ValueError:
        # Re-raise ValueError for not found errors
        raise
    except Exception as e:
        logger.error(f"Error deleting optimization run {run_id}: {str(e)}", exc_info=True)
        raise
