"""
Command-line interface for Monte Carlo simulation on optimization strategies.

This module provides an interactive CLI for selecting optimization runs and strategies,
then running Monte Carlo simulations on them.
"""

import logging
import sys
from typing import Optional, Dict, Any, List
from datetime import datetime
import numpy as np

from backend.db.optimization import get_optimization_runs, get_optimization_run_details
from .data_converter import prepare_strategy_for_simulation, validate_simulation_data
from .scenarios import ScenarioRunner
from .utils import generate_summary_report, format_cost, format_impact

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def print_header(text: str, char: str = "="):
    """Print a formatted header."""
    print(f"\n{char * 80}")
    print(text.center(80))
    print(f"{char * 80}\n")


def print_runs_table(runs: List[Dict[str, Any]]):
    """Print a formatted table of optimization runs."""
    if not runs:
        print("No optimization runs found.")
        return
    
    print(f"{'ID':<8} {'Session ID':<20} {'Date':<20} {'Description':<30}")
    print("-" * 80)
    
    for run in runs:
        run_id = run.get('id', 'N/A')
        session_id = run.get('session_id', 'N/A')[:18]
        
        # Format date
        run_date = run.get('run_date', 'N/A')
        if isinstance(run_date, str):
            try:
                dt = datetime.fromisoformat(run_date.replace('Z', '+00:00'))
                run_date = dt.strftime('%Y-%m-%d %H:%M')
            except:
                pass
        
        description = (run.get('description') or 'No description')[:28]
        
        print(f"{run_id:<8} {session_id:<20} {str(run_date):<20} {description:<30}")


def print_strategies_table(strategies: List[Dict[str, Any]]):
    """Print a formatted table of strategies."""
    if not strategies:
        print("No strategies found for this run.")
        return
    
    print(f"\n{'ID':<8} {'Strategy Name':<25} {'Sites':<8} {'Timeline':<12} {'Cost/Pt':<12}")
    print("-" * 80)
    
    for strategy in strategies:
        strat_id = strategy.get('id', 'N/A')
        name = strategy.get('strategy_name', 'N/A')[:23]
        n_sites = len(strategy.get('sites', []))
        
        metrics = strategy.get('metrics', {})
        timeline = metrics.get('projected_lpi', 0)
        cost_per_patient = metrics.get('cost_per_patient', 0)
        
        print(
            f"{strat_id:<8} {name:<25} {n_sites:<8} "
            f"{timeline:<12.1f} ${cost_per_patient:<11,.0f}"
        )


def select_optimization_run() -> Optional[Dict[str, Any]]:
    """
    Prompt user to select an optimization run.
    
    Returns:
        Selected run details or None if cancelled
    """
    try:
        print_header("SELECT OPTIMIZATION RUN")
        
        # Fetch all runs
        print("Fetching optimization runs...")
        runs = get_optimization_runs()
        
        if not runs:
            print("No optimization runs found in the database.")
            return None
        
        # Display runs
        print_runs_table(runs)
        
        # Prompt for selection
        while True:
            try:
                user_input = input("\nEnter optimization run ID (or 'q' to quit): ").strip()
                
                if user_input.lower() == 'q':
                    print("Cancelled.")
                    return None
                
                run_id = int(user_input)
                
                # Fetch run details
                print(f"\nFetching details for run {run_id}...")
                run_details = get_optimization_run_details(run_id)
                
                if not run_details:
                    print(f"No run found with ID {run_id}. Please try again.")
                    continue
                
                return run_details
                
            except ValueError:
                print("Invalid input. Please enter a numeric run ID or 'q' to quit.")
            except Exception as e:
                logger.error(f"Error fetching run details: {e}")
                print(f"Error: {e}")
                return None
                
    except KeyboardInterrupt:
        print("\n\nCancelled by user.")
        return None


def select_strategy(run_details: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """
    Prompt user to select a strategy from the run.
    
    Args:
        run_details: Optimization run details with strategies
        
    Returns:
        Selected strategy or None if cancelled
    """
    try:
        print_header("SELECT STRATEGY")
        
        strategies = run_details.get('strategies', [])
        
        if not strategies:
            print("This run has no strategies.")
            return None
        
        # Display strategies
        print(f"Optimization Run: {run_details.get('session_id')}")
        print_strategies_table(strategies)
        
        # Prompt for selection
        while True:
            try:
                user_input = input("\nEnter strategy ID (or 'q' to quit): ").strip()
                
                if user_input.lower() == 'q':
                    print("Cancelled.")
                    return None
                
                strategy_id = int(user_input)
                
                # Find strategy
                selected = next(
                    (s for s in strategies if s.get('id') == strategy_id),
                    None
                )
                
                if not selected:
                    print(f"No strategy found with ID {strategy_id}. Please try again.")
                    continue
                
                return selected
                
            except ValueError:
                print("Invalid input. Please enter a numeric strategy ID or 'q' to quit.")
            except KeyboardInterrupt:
                print("\n\nCancelled by user.")
                return None
                
    except Exception as e:
        logger.error(f"Error selecting strategy: {e}")
        print(f"Error: {e}")
        return None


def run_simulation_for_strategy(
    strategy: Dict[str, Any],
    run_constraints: Dict[str, Any],
    n_simulations: int = 1000
) -> Optional[Dict[str, Any]]:
    """
    Run Monte Carlo simulation for a selected strategy.
    
    Args:
        strategy: Strategy data
        run_constraints: Optimization run constraints
        n_simulations: Number of simulations to run
        
    Returns:
        Simulation results or None if failed
    """
    try:
        print_header("RUNNING MONTE CARLO SIMULATION")
        
        strategy_name = strategy.get('strategy_name', 'Unknown')
        print(f"Strategy: {strategy_name}")
        print(f"Number of sites: {len(strategy.get('sites', []))}")

        # Print the strategy's metrics for comparison
        metrics = strategy.get('metrics', {})
        timeline = metrics.get('projected_lpi', 0)
        cost_per_patient = metrics.get('cost_per_patient', 0)
        diversity = metrics.get('diversity_index', 0)
        quality_risk = metrics.get('risk_profile', 0)

        print("\nSelected Strategy Metrics (from optimization):")
        print(f"  - Projected Timeline: {timeline:.1f} months")
        print(f"  - Projected Cost/Patient: {format_cost(cost_per_patient)}")
        print(f"  - Projected Diversity Index: {diversity:.2f}")
        print(f"  - Projected Quality Risk: {quality_risk:.1f}%")
        
        # Prepare data
        print("\nPreparing data for simulation...")
        sites_df, sim_params = prepare_strategy_for_simulation(
            strategy,
            run_constraints
        )
        
        # Validate data
        validate_simulation_data(sites_df)
        
        print(f"Target enrollment: {sim_params['patients_target']} patients")
        print(f"Running {n_simulations} simulations...")
        
        # Run baseline simulation
        runner = ScenarioRunner(
            sites_df=sites_df,
            patients_target=sim_params['patients_target'],
            n_simulations=n_simulations,
            max_months=sim_params['max_months']
        )
        
        baseline = runner.run_baseline()
        
        # Display results
        print_header("BASELINE RESULTS", char="-")
        print(f"Median Timeline: {baseline.median_timeline:.1f} months")
        print(f"Median Cost: {format_cost(baseline.median_cost)}")
        print(f"Median Diversity: {baseline.median_diversity:.2f}")
        print(f"Median Quality Risk: {baseline.median_quality_risk:.1f}%")
        print(f"Success Rate: {baseline.success_rate:.1f}%")
        
        print(f"\nTimeline Range (P25-P90): {baseline.p25_timeline:.1f} - {baseline.p90_timeline:.1f} months")
        print(f"Cost Range (P25-P90): {format_cost(baseline.p25_cost)} - {format_cost(baseline.p90_cost)}")
        print(f"Diversity Range (P10-P75): {baseline.p10_diversity:.2f} - {np.percentile(baseline.diversity_results, 75):.2f}")
        print(f"Quality Risk Range (P25-P90): {np.percentile(baseline.quality_risk_results, 25):.1f}% - {baseline.p90_quality_risk:.1f}%")
        
        # Ask if user wants to run scenarios
        print("\n" + "=" * 80)
        user_input = input("\nRun additional scenarios? (y/n): ").strip().lower()
        
        scenarios_results = []
        
        if user_input == 'y':
            scenarios_results = run_additional_scenarios(runner, baseline)
        
        return {
            'strategy_name': strategy_name,
            'baseline': baseline,
            'scenarios': scenarios_results,
            'simulation_params': sim_params
        }
        
    except Exception as e:
        logger.error(f"Error running simulation: {e}", exc_info=True)
        print(f"\nError running simulation: {e}")
        return None


def run_additional_scenarios(runner: ScenarioRunner, baseline) -> List[Dict[str, Any]]:
    """
    Prompt user to run additional scenarios.
    
    Args:
        runner: ScenarioRunner instance
        baseline: Baseline results
        
    Returns:
        List of scenario results
    """
    results = []
    
    scenarios_menu = """
Available Scenarios:
1. Site Dropout (specify number of sites)
2. Site Underperformance (specify number and percentage)
3. Regulatory Delay (specify country and months)
4. Budget Cut (specify percentage)
5. Increased Dropout Rate (specify percentage)
6. Supply Disruption (specify start month and duration)
7. Done (return to main menu)
"""
    
    while True:
        print("\n" + "=" * 80)
        print(scenarios_menu)
        
        try:
            choice = input("Select scenario (1-7): ").strip()
            
            if choice == '7':
                break
            
            elif choice == '1':
                n_sites = int(input("Number of sites to drop: "))
                result = runner.run_site_dropout(n_sites_dropped=n_sites)
                print_scenario_result(result)
                results.append(result)
            
            elif choice == '2':
                n_sites = int(input("Number of underperforming sites: "))
                reduction = float(input("Performance reduction (0-1, e.g., 0.4 for 40%): "))
                result = runner.run_site_underperformance(n_sites, reduction)
                print_scenario_result(result)
                results.append(result)
            
            elif choice == '3':
                country = input("Country name: ")
                delay = int(input("Delay in months: "))
                result = runner.run_regulatory_delay(country, delay)
                print_scenario_result(result)
                results.append(result)
            
            elif choice == '4':
                cut_pct = float(input("Budget cut percentage (0-1, e.g., 0.2 for 20%): "))
                result = runner.run_budget_cut(cut_pct)
                print("\n" + "-" * 80)
                print(f"Scenario: {result.scenario_name}")
                if result.budget_cap is not None:
                    print(f"Budget Cap: {format_cost(result.budget_cap)}")
                print(f"Success Rate: {result.success_rate:.1f}% (simulations that met target within budget)")
                if result.timeline_results:
                    print(f"Median Timeline (for successful runs): {result.median_timeline:.1f} months")
                    print(f"  Impact: {format_impact(result.timeline_impact)}")
                    print(f"Median Cost (for successful runs): {format_cost(result.median_cost)}")
                    print(f"  Impact: {format_impact(result.cost_impact, is_cost=True)}")
                results.append(result)
            
            elif choice == '5':
                increase = float(input("Dropout increase (0-1, e.g., 0.15 for 15%): "))
                result = runner.run_increased_dropout(increase)
                print_scenario_result(result)
                results.append(result)
            
            elif choice == '6':
                start_month = int(input("Disruption start month: "))
                duration = int(input("Duration in months: "))
                result = runner.run_supply_disruption(start_month, duration)
                print_scenario_result(result)
                results.append(result)
            
            else:
                print("Invalid choice. Please select 1-7.")
        
        except ValueError as e:
            print(f"Invalid input: {e}")
        except KeyboardInterrupt:
            print("\n\nReturning to main menu...")
            break
        except Exception as e:
            logger.error(f"Error running scenario: {e}")
            print(f"Error: {e}")
    
    return results


def print_scenario_result(result):
    """Print formatted scenario result."""
    print("\n" + "-" * 80)
    print(f"Scenario: {result.scenario_name}")
    
    # Timeline and Cost
    print(f"Median Timeline: {result.median_timeline:.1f} months (P90: {result.p90_timeline:.1f})")
    print(f"  Impact: {format_impact(result.timeline_impact, unit=' months')}")
    print(f"Median Cost: {format_cost(result.median_cost)} (P90: {format_cost(result.p90_cost)})")
    print(f"  Impact: {format_impact(result.cost_impact, is_cost=True)}")
    
    # Diversity and Quality
    print(f"Median Diversity: {result.median_diversity:.2f} (P10: {result.p10_diversity:.2f})")
    print(f"  Impact: {format_impact(result.diversity_impact, unit='', decimals=2)}")
    print(f"Median Quality Risk: {result.median_quality_risk:.1f}% (P90: {result.p90_quality_risk:.1f}%)")
    print(f"  Impact: {format_impact(result.quality_risk_impact, unit='%')}")
    
    print(f"Success Rate: {result.success_rate:.1f}%")


def main():
    """Main CLI entry point."""
    try:
        print_header("MONTE CARLO SIMULATION FOR OPTIMIZATION STRATEGIES")
        print("This tool allows you to run Monte Carlo simulations on optimization strategies.")
        
        while True:
            # Step 1: Select run
            run_details = select_optimization_run()
            if not run_details:
                break
            
            # Step 2: Select strategy
            strategy = select_strategy(run_details)
            if not strategy:
                continue
            
            # Step 3: Run simulation
            results = run_simulation_for_strategy(
                strategy,
                run_details.get('constraints', {}),
                n_simulations=1000
            )
            
            if not results:
                continue
            
            # Ask if user wants to continue
            print("\n" + "=" * 80)
            user_input = input("\nRun simulation for another strategy? (y/n): ").strip().lower()
            if user_input != 'y':
                break
        
        print("\nThank you for using the MC Simulation tool!")
        
    except KeyboardInterrupt:
        print("\n\nExiting...")
    except Exception as e:
        logger.error(f"Unexpected error: {e}", exc_info=True)
        print(f"\nUnexpected error: {e}")
        sys.exit(1)


if __name__ == '__main__':
    main()
