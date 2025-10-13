"""
FastAPI routes for Monte Carlo simulation endpoints.

This module defines the FastAPI router and endpoints for MC simulation functionality.
"""

from fastapi import APIRouter, HTTPException, Query
from typing import Dict, Any

from .api import (
    SimulationRequest,
    ScenarioRequest,
    BatchScenarioRequest,
    SimulationResponse,
    ScenarioResponse,
    get_runs_list,
    get_run_strategies,
    run_baseline_simulation,
    run_scenario_simulation,
    run_batch_scenarios
)

# Create router
router = APIRouter(
    prefix="/api/mc-simulation",
    tags=["Monte Carlo Simulation"]
)


@router.get("/runs", response_model=Dict[str, Any])
async def list_optimization_runs():
    """
    Get list of all optimization runs available for simulation.
    
    Returns:
        List of optimization runs with basic information
    """
    result = get_runs_list()
    
    if not result['success']:
        raise HTTPException(status_code=500, detail=result.get('error', 'Unknown error'))
    
    return result


@router.get("/runs/{run_id}/strategies", response_model=Dict[str, Any])
async def list_run_strategies(run_id: int):
    """
    Get strategies for a specific optimization run.
    
    Args:
        run_id: ID of the optimization run
        
    Returns:
        List of strategies with metrics
    """
    result = get_run_strategies(run_id)
    
    if not result['success']:
        raise HTTPException(
            status_code=404 if 'not found' in result.get('error', '').lower() else 500,
            detail=result.get('error', 'Unknown error')
        )
    
    return result


@router.post("/simulate/baseline", response_model=SimulationResponse)
async def simulate_baseline(request: SimulationRequest):
    """
    Run baseline Monte Carlo simulation for a strategy.
    
    Args:
        request: Simulation request with strategy_id, run_id, and parameters
        
    Returns:
        Baseline simulation results
    """
    response = run_baseline_simulation(request)
    
    if not response.success:
        raise HTTPException(status_code=400, detail=response.message)
    
    return response


@router.post("/simulate/scenario")
async def simulate_scenario(
    strategy_id: int = Query(..., description="Strategy ID"),
    run_id: int = Query(..., description="Run ID"),
    scenario: ScenarioRequest = ...,
    n_simulations: int = Query(1000, ge=100, le=10000)
):
    """
    Run a specific scenario simulation.
    
    Args:
        strategy_id: ID of the strategy
        run_id: ID of the optimization run
        scenario: Scenario configuration
        n_simulations: Number of simulations
        
    Returns:
        Scenario simulation results
    """
    result = run_scenario_simulation(strategy_id, run_id, scenario, n_simulations)
    
    if not result.get('success'):
        raise HTTPException(status_code=400, detail=result.get('error', 'Unknown error'))
    
    return result


@router.post("/simulate/batch", response_model=ScenarioResponse)
async def simulate_batch_scenarios(request: BatchScenarioRequest):
    """
    Run multiple scenarios in batch for a strategy.
    
    Args:
        request: Batch scenario request with strategy, run, and scenarios list
        
    Returns:
        Batch simulation results with baseline and all scenarios
    """
    response = run_batch_scenarios(request)
    
    if not response.success:
        raise HTTPException(status_code=400, detail=response.message)
    
    return response


@router.get("/health")
async def health_check():
    """Health check endpoint for MC simulation service."""
    return {
        "status": "healthy",
        "service": "Monte Carlo Simulation",
        "version": "1.0.0"
    }
