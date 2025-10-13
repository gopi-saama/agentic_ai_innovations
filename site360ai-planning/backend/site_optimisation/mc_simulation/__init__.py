"""
Monte Carlo Simulation Module for Clinical Trial Scenarios

This module provides comprehensive Monte Carlo simulation capabilities for
modeling various clinical trial scenarios including site dropouts, regulatory
delays, budget constraints, supply disruptions, and more.

Main Components:
- TrialSimulator: Core simulation engine
- ScenarioRunner: High-level interface for running predefined scenarios
- SimulationResult: Result data structure
- Data converter: Transform optimization strategies to simulation format
- CLI: Interactive command-line interface
- API: FastAPI endpoints for programmatic access
- Utility functions for visualization and reporting

Example Usage:
    from site_optimisation.mc_simulation import ScenarioRunner, prepare_sites_dataframe
    
    # Prepare data
    sites_df = prepare_sites_dataframe(sites_data)
    
    # Initialize runner
    runner = ScenarioRunner(
        sites_df=sites_df,
        patients_target=600,
        n_simulations=1000
    )
    
    # Run baseline
    baseline = runner.run_baseline()
    
    # Run scenarios
    dropout_result = runner.run_site_dropout(n_sites_dropped=3)
    delay_result = runner.run_regulatory_delay('United States', 2)

For Optimization Strategy Simulation:
    from site_optimisation.mc_simulation.data_converter import prepare_strategy_for_simulation
    from site_optimisation.mc_simulation import ScenarioRunner
    
    # Prepare strategy data
    sites_df, params = prepare_strategy_for_simulation(strategy_data, constraints)
    
    # Run simulation
    runner = ScenarioRunner(sites_df, params['patients_target'])
    baseline = runner.run_baseline()
"""

from .simulator import TrialSimulator, prepare_sites_dataframe
from .scenarios import ScenarioRunner, SimulationResult
from .utils import (
    plot_results,
    plot_comparison,
    calculate_statistics,
    format_cost,
    format_impact,
    generate_summary_report,
    save_results_to_json
)

# Import data converter functions
from .data_converter import (
    convert_strategy_sites_to_simulation_format,
    prepare_strategy_for_simulation,
    validate_simulation_data
)

__all__ = [
    # Core classes
    'TrialSimulator',
    'ScenarioRunner',
    'SimulationResult',
    
    # Data preparation
    'prepare_sites_dataframe',
    
    # Strategy conversion
    'convert_strategy_sites_to_simulation_format',
    'prepare_strategy_for_simulation',
    'validate_simulation_data',
    
    # Visualization
    'plot_results',
    'plot_comparison',
    
    # Analysis
    'calculate_statistics',
    
    # Formatting
    'format_cost',
    'format_impact',
    
    # Reporting
    'generate_summary_report',
    'save_results_to_json',
]

__version__ = '1.1.0'
