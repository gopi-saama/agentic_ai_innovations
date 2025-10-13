"""
API endpoints for Monte Carlo simulation on optimization strategies.

This module provides FastAPI endpoints for running MC simulations on
optimization strategies retrieved from the database.
"""

import logging
from typing import Dict, Any, List, Optional
from datetime import datetime

from pydantic import BaseModel, Field

from backend.db.optimization import get_optimization_runs, get_optimization_run_details
from .data_converter import prepare_strategy_for_simulation, validate_simulation_data
from .scenarios import ScenarioRunner, SimulationResult
from .utils import calculate_statistics

logger = logging.getLogger(__name__)


# Pydantic models for API

class SimulationRequest(BaseModel):
    """Request model for running a simulation."""
    strategy_id: int = Field(..., description="ID of the optimization strategy")
    run_id: int = Field(..., description="ID of the optimization run")
    n_simulations: int = Field(1000, ge=100, le=10000, description="Number of simulations")
    max_months: int = Field(120, ge=12, le=240, description="Maximum simulation duration")


class ScenarioRequest(BaseModel):
    """Request model for running a specific scenario."""
    scenario_type: str = Field(
        ...,
        description="Type of scenario",
        pattern="^(site_dropout|underperformance|regulatory_delay|budget_cut|increased_dropout|supply_disruption|seasonal_variation)$"
    )
    parameters: Dict[str, Any] = Field({}, description="Scenario-specific parameters")


class BatchScenarioRequest(BaseModel):
    """Request for running multiple scenarios."""
    strategy_id: int
    run_id: int
    scenarios: List[ScenarioRequest]
    n_simulations: int = 1000


class SimulationResponse(BaseModel):
    """Response model for simulation results."""
    success: bool
    strategy_name: str
    baseline: Dict[str, Any]
    simulation_params: Dict[str, Any]
    message: Optional[str] = None


class ScenarioResponse(BaseModel):
    """Response model for scenario results."""
    success: bool
    strategy_name: str
    baseline: Dict[str, Any]
    scenario_results: List[Dict[str, Any]]
    message: Optional[str] = None


# Utility functions

def result_to_dict(result: SimulationResult) -> Dict[str, Any]:
    """Convert SimulationResult to dictionary for JSON serialization."""
    return {
        'scenario_name': result.scenario_name,
        'success_rate': result.success_rate,
        
        # Timeline
        'median_timeline': result.median_timeline,
        'p25_timeline': result.p25_timeline,
        'p75_timeline': result.p75_timeline,
        'p90_timeline': result.p90_timeline,
        'timeline_impact': result.timeline_impact,
        
        # Cost
        'median_cost': result.median_cost,
        'p25_cost': result.p25_cost,
        'p75_cost': result.p75_cost,
        'p90_cost': result.p90_cost,
        'cost_impact': result.cost_impact,
        
        # Diversity
        'median_diversity': result.median_diversity,
        'p10_diversity': result.p10_diversity, # Worst-case
        'diversity_impact': result.diversity_impact,
        
        # Quality Risk
        'median_quality_risk': result.median_quality_risk,
        'p90_quality_risk': result.p90_quality_risk, # Worst-case
        'quality_risk_impact': result.quality_risk_impact,
        
        'statistics': {
            'timeline': calculate_statistics(result.timeline_results),
            'cost': calculate_statistics(result.cost_results),
            'diversity': calculate_statistics(result.diversity_results),
            'quality_risk': calculate_statistics(result.quality_risk_results)
        }
    }


# API endpoint handlers

def get_runs_list() -> Dict[str, Any]:
    """
    Get list of all optimization runs.
    
    Returns:
        Dict with success flag and runs list
    """
    try:
        runs = get_optimization_runs()
        
        # Format runs for response
        formatted_runs = []
        for run in runs:
            formatted_runs.append({
                'id': run.get('id'),
                'session_id': run.get('session_id'),
                'run_date': run.get('run_date'),
                'description': run.get('description'),
                'n_strategies': len(run.get('strategies', [])) if isinstance(run.get('strategies'), list) else 0
            })
        
        return {
            'success': True,
            'runs': formatted_runs,
            'count': len(formatted_runs)
        }
    
    except Exception as e:
        logger.error(f"Error fetching optimization runs: {e}", exc_info=True)
        return {
            'success': False,
            'error': str(e),
            'runs': []
        }


def get_run_strategies(run_id: int) -> Dict[str, Any]:
    """
    Get strategies for a specific optimization run.
    
    Args:
        run_id: ID of the optimization run
        
    Returns:
        Dict with success flag and strategies list
    """
    try:
        run_details = get_optimization_run_details(run_id)
        
        if not run_details:
            return {
                'success': False,
                'error': f'No run found with ID {run_id}',
                'strategies': []
            }
        
        strategies = run_details.get('strategies', [])
        
        # Format strategies for response
        formatted_strategies = []
        for strat in strategies:
            formatted_strategies.append({
                'id': strat.get('id'),
                'strategy_name': strat.get('strategy_name'),
                'n_sites': len(strat.get('sites', [])),
                'metrics': strat.get('metrics'),
                'weights': strat.get('weights'),
                'scores': strat.get('scores')
            })
        
        return {
            'success': True,
            'run_id': run_id,
            'session_id': run_details.get('session_id'),
            'strategies': formatted_strategies,
            'count': len(formatted_strategies)
        }
    
    except Exception as e:
        logger.error(f"Error fetching strategies for run {run_id}: {e}", exc_info=True)
        return {
            'success': False,
            'error': str(e),
            'strategies': []
        }


def run_baseline_simulation(request: SimulationRequest) -> SimulationResponse:
    """
    Run baseline Monte Carlo simulation for a strategy.
    
    Args:
        request: Simulation request parameters
        
    Returns:
        Simulation response with baseline results
    """
    try:
        # Fetch run and strategy details
        run_details = get_optimization_run_details(request.run_id)
        
        if not run_details:
            return SimulationResponse(
                success=False,
                strategy_name='',
                baseline={},
                simulation_params={},
                message=f'No run found with ID {request.run_id}'
            )
        
        # Find the strategy
        strategies = run_details.get('strategies', [])
        strategy = next(
            (s for s in strategies if s.get('id') == request.strategy_id),
            None
        )
        
        if not strategy:
            return SimulationResponse(
                success=False,
                strategy_name='',
                baseline={},
                simulation_params={},
                message=f'No strategy found with ID {request.strategy_id}'
            )
        
        # Prepare data
        sites_df, sim_params = prepare_strategy_for_simulation(
            strategy,
            run_details.get('constraints', {})
        )
        
        # Validate
        validate_simulation_data(sites_df)
        
        # Override with request parameters
        sim_params['n_simulations'] = request.n_simulations
        sim_params['max_months'] = request.max_months
        
        # Run simulation
        runner = ScenarioRunner(
            sites_df=sites_df,
            patients_target=sim_params['patients_target'],
            n_simulations=request.n_simulations,
            max_months=request.max_months
        )
        
        baseline = runner.run_baseline()
        
        return SimulationResponse(
            success=True,
            strategy_name=strategy.get('strategy_name', 'Unknown'),
            baseline=result_to_dict(baseline),
            simulation_params=sim_params,
            message='Simulation completed successfully'
        )
    
    except Exception as e:
        logger.error(f"Error running simulation: {e}", exc_info=True)
        return SimulationResponse(
            success=False,
            strategy_name='',
            baseline={},
            simulation_params={},
            message=f'Error: {str(e)}'
        )


def run_scenario_simulation(
    strategy_id: int,
    run_id: int,
    scenario: ScenarioRequest,
    n_simulations: int = 1000
) -> Dict[str, Any]:
    """
    Run a specific scenario simulation.
    
    Args:
        strategy_id: Strategy ID
        run_id: Run ID
        scenario: Scenario request
        n_simulations: Number of simulations
        
    Returns:
        Scenario results dictionary
    """
    try:
        # Fetch data
        run_details = get_optimization_run_details(run_id)
        if not run_details:
            return {'success': False, 'error': f'No run found with ID {run_id}'}
        
        strategies = run_details.get('strategies', [])
        strategy = next((s for s in strategies if s.get('id') == strategy_id), None)
        if not strategy:
            return {'success': False, 'error': f'No strategy found with ID {strategy_id}'}
        
        # Prepare data
        sites_df, sim_params = prepare_strategy_for_simulation(
            strategy,
            run_details.get('constraints', {})
        )
        
        # Create runner
        runner = ScenarioRunner(
            sites_df=sites_df,
            patients_target=sim_params['patients_target'],
            n_simulations=n_simulations
        )
        
        # Run baseline first
        baseline = runner.run_baseline()
        
        # Run scenario based on type
        scenario_result = None
        params = scenario.parameters
        
        if scenario.scenario_type == 'site_dropout':
            scenario_result = runner.run_site_dropout(
                n_sites_dropped=params.get('n_sites', 3)
            )
        
        # elif scenario.scenario_type == 'underperformance':
        #     scenario_result = runner.run_site_underperformance(
        #         n_sites=params.get('n_sites', 5),
        #         performance_reduction=params.get('reduction', 0.4)
        #     )
        
        # elif scenario.scenario_type == 'regulatory_delay':
        #     scenario_result = runner.run_regulatory_delay(
        #         country=params.get('country', 'United States'),
        #         delay_months=params.get('delay_months', 2)
        #     )
        
        # elif scenario.scenario_type == 'budget_cut':
        #     scenario_result = runner.run_budget_cut(
        #         budget_cut_percent=params.get('cut_percent', 0.2)
        #     )
        #     # Budget cut returns dict, not SimulationResult
        #     return {
        #         'success': True,
        #         'strategy_name': strategy.get('strategy_name'),
        #         'baseline': result_to_dict(baseline),
        #         'scenario': scenario_result
        #     }
        
        # elif scenario.scenario_type == 'increased_dropout':
        #     scenario_result = runner.run_increased_dropout(
        #         dropout_increase_percent=params.get('increase', 0.15)
        #     )
        
        # elif scenario.scenario_type == 'supply_disruption':
        #     scenario_result = runner.run_supply_disruption(
        #         disruption_start_month=params.get('start_month', 6),
        #         disruption_duration_months=params.get('duration', 3)
        #     )
        
        # elif scenario.scenario_type == 'seasonal_variation':
        #     scenario_result = runner.run_seasonal_variation(
        #         months=params.get('months', [11]),
        #         regions=params.get('regions', ['Europe']),
        #         multiplier=params.get('multiplier', 0.5)
        #     )
        
        else:
            return {
                'success': False,
                'error': f'Unknown scenario type: {scenario.scenario_type}'
            }
        
        return {
            'success': True,
            'strategy_name': strategy.get('strategy_name'),
            'baseline': result_to_dict(baseline),
            'scenario': result_to_dict(scenario_result)
        }
    
    except Exception as e:
        logger.error(f"Error running scenario: {e}", exc_info=True)
        return {'success': False, 'error': str(e)}


def run_batch_scenarios(request: BatchScenarioRequest) -> ScenarioResponse:
    """
    Run multiple scenarios in batch.
    
    Args:
        request: Batch scenario request
        
    Returns:
        Response with all scenario results
    """
    try:
        # Fetch data
        run_details = get_optimization_run_details(request.run_id)
        if not run_details:
            return ScenarioResponse(
                success=False,
                strategy_name='',
                baseline={},
                scenario_results=[],
                message=f'No run found with ID {request.run_id}'
            )
        
        strategies = run_details.get('strategies', [])
        strategy = next((s for s in strategies if s.get('id') == request.strategy_id), None)
        if not strategy:
            return ScenarioResponse(
                success=False,
                strategy_name='',
                baseline={},
                scenario_results=[],
                message=f'No strategy found with ID {request.strategy_id}'
            )
        
        # Prepare data
        sites_df, sim_params = prepare_strategy_for_simulation(
            strategy,
            run_details.get('constraints', {})
        )
        
        # Create runner
        runner = ScenarioRunner(
            sites_df=sites_df,
            patients_target=sim_params['patients_target'],
            n_simulations=request.n_simulations
        )
        
        # Run baseline
        baseline = runner.run_baseline()
        
        # Run each scenario
        scenario_results = []
        for scenario in request.scenarios:
            result = run_scenario_simulation(
                request.strategy_id,
                request.run_id,
                scenario,
                request.n_simulations
            )
            if result.get('success'):
                scenario_results.append(result.get('scenario', {}))
        
        return ScenarioResponse(
            success=True,
            strategy_name=strategy.get('strategy_name', 'Unknown'),
            baseline=result_to_dict(baseline),
            scenario_results=scenario_results,
            message=f'Successfully ran {len(scenario_results)} scenarios'
        )
    
    except Exception as e:
        logger.error(f"Error running batch scenarios: {e}", exc_info=True)
        return ScenarioResponse(
            success=False,
            strategy_name='',
            baseline={},
            scenario_results=[],
            message=f'Error: {str(e)}'
        )
