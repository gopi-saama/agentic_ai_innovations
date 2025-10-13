"""
Example script demonstrating Monte Carlo simulation usage.

This script replicates the scenarios from the original sample script
using the new module structure.
"""

import json
from pathlib import Path

from backend.db.optimization import get_optimization_runs, get_optimization_run_details
from . import (
    ScenarioRunner,
    plot_results,
    generate_summary_report
)
from .data_converter import prepare_strategy_for_simulation


def run_all_scenarios():
    """
    Run all example scenarios using data from the most recent optimization run
    in the database.
    """
    # --- 1. Load and Parse the Data from DB ---
    print("Fetching latest optimization run from the database...")
    try:
        runs = get_optimization_runs()
        if not runs:
            print("No optimization runs found in the database.")
            return

        latest_run_id = runs[0]['id']
        print(f"Found latest run with ID: {latest_run_id}")

        run_details = get_optimization_run_details(latest_run_id)
        if not run_details or not run_details.get('strategies'):
            print(f"Run {latest_run_id} has no strategies to simulate.")
            return

        # Select the first strategy for the example
        strategy_to_sim = run_details['strategies'][0]
        run_constraints = run_details.get('constraints', {})

        print(f"Selected strategy '{strategy_to_sim.get('strategy_name')}' for simulation.")

        # Prepare data using the converter
        sites_df, sim_params = prepare_strategy_for_simulation(
            strategy_to_sim, run_constraints
        )
        print(f"Loaded {len(sites_df)} sites for simulation.")

    except Exception as e:
        print(f"Error fetching data from the database: {e}")
        return
    
    # --- 2. Initialize Scenario Runner ---
    runner = ScenarioRunner(
        sites_df=sites_df,
        patients_target=sim_params.get('patients_target', 600),
        n_simulations=sim_params.get('n_simulations', 1000),
        max_months=sim_params.get('max_months', 120)
    )
    
    # --- 3. Run Baseline ---
    print("\n" + "="*80)
    print("BASELINE SIMULATION")
    print("="*80)
    
    baseline = runner.run_baseline()
    print(f"Median Timeline: {baseline.median_timeline:.1f} months")
    print(f"Median Cost: ${baseline.median_cost/1e6:.2f}M")
    print(f"Success Rate: {baseline.success_rate:.1f}%")
    
    plot_results(
        baseline.timeline_results,
        "Baseline Timeline Distribution",
        "Months to Completion",
        save_path="baseline_timeline.png"
    )
    
    # Store results for summary
    all_results = []
    all_results.append({
        'scenario_name': baseline.scenario_name,
        'median_timeline': baseline.median_timeline,
        'median_cost': baseline.median_cost,
        'success_rate': baseline.success_rate
    })
    
    # --- 4. Scenario 1: Site Dropouts ---
    print("\n" + "="*80)
    print("SCENARIO 1: 3 Sites Drop Out Unexpectedly")
    print("="*80)
    
    s1 = runner.run_site_dropout(n_sites_dropped=3)
    print(f"Median Timeline: {s1.median_timeline:.1f} months")
    print(f"Impact: {s1.timeline_impact:+.1f} months")
    print(f"Median Cost: ${s1.median_cost/1e6:.2f}M")
    print(f"Impact: ${s1.cost_impact/1e6:+.2f}M")
    
    plot_results(
        s1.timeline_results,
        "S1: Site Dropout Timeline",
        "Months to Completion",
        baseline_median=baseline.median_timeline,
        save_path="s1_dropout_timeline.png"
    )
    
    all_results.append({
        'scenario_name': s1.scenario_name,
        'median_timeline': s1.median_timeline,
        'median_cost': s1.median_cost,
        'timeline_impact': s1.timeline_impact,
        'cost_impact': s1.cost_impact,
        'success_rate': s1.success_rate
    })
    
    # --- 5. Scenario 2: Site Underperformance ---
    print("\n" + "="*80)
    print("SCENARIO 2: 5 Sites Underperform by 40%")
    print("="*80)
    
    s2 = runner.run_site_underperformance(n_sites=5, performance_reduction=0.4)
    print(f"Median Timeline: {s2.median_timeline:.1f} months")
    print(f"Impact: {s2.timeline_impact:+.1f} months")
    print(f"Median Cost: ${s2.median_cost/1e6:.2f}M")
    print(f"Impact: ${s2.cost_impact/1e6:+.2f}M")
    
    plot_results(
        s2.timeline_results,
        "S2: Site Underperformance Timeline",
        "Months to Completion",
        baseline_median=baseline.median_timeline,
        save_path="s2_underperform_timeline.png"
    )
    
    all_results.append({
        'scenario_name': s2.scenario_name,
        'median_timeline': s2.median_timeline,
        'median_cost': s2.median_cost,
        'timeline_impact': s2.timeline_impact,
        'cost_impact': s2.cost_impact,
        'success_rate': s2.success_rate
    })
    
    # --- 6. Scenario 3: Timeline Acceleration ---
    print("\n" + "="*80)
    print("SCENARIO 3: Accelerate Timeline by 25%")
    print("="*80)
    
    s3 = runner.run_timeline_acceleration(acceleration_factor=0.75)
    print(f"Baseline Median: {s3.median_timeline:.1f} months")
    print(f"Target Timeline: {s3.target_timeline:.1f} months")
    print(f"Success Probability: {s3.success_probability:.1f}%")

    all_results.append({
        'scenario_name': s3.scenario_name,
        'median_timeline': s3.target_timeline, # Use target as the metric for this scenario
        'median_cost': None,
        'success_rate': s3.success_probability
    })
    
    # --- 7. Scenario 4: Geographic Shift ---
    print("\n" + "="*80)
    print("SCENARIO 4: Shift 30% Capacity from Europe to North America")
    print("="*80)
    
    s4 = runner.run_geographic_shift(
        from_region='Europe',
        to_region='North America',
        capacity_shift_percent=0.3
    )
    print(f"Median Timeline: {s4.median_timeline:.1f} months")
    print(f"Impact: {s4.timeline_impact:+.1f} months")
    print(f"Median Cost: ${s4.median_cost/1e6:.2f}M")
    print(f"Impact: ${s4.cost_impact/1e6:+.2f}M")
    
    plot_results(
        s4.timeline_results,
        "S4: Geographic Shift Timeline",
        "Months to Completion",
        baseline_median=baseline.median_timeline,
        save_path="s4_geographic_timeline.png"
    )
    
    all_results.append({
        'scenario_name': s4.scenario_name,
        'median_timeline': s4.median_timeline,
        'median_cost': s4.median_cost,
        'timeline_impact': s4.timeline_impact,
        'cost_impact': s4.cost_impact,
        'success_rate': s4.success_rate
    })
    
    # --- 8. Scenario 5: Regulatory Delay ---
    print("\n" + "="*80)
    print("SCENARIO 5: 2-Month FDA Activation Delay in US")
    print("="*80)
    
    s5 = runner.run_regulatory_delay(country='United States', delay_months=2)
    print(f"Median Timeline: {s5.median_timeline:.1f} months")
    print(f"Impact: {s5.timeline_impact:+.1f} months")
    print(f"Median Cost: ${s5.median_cost/1e6:.2f}M")
    print(f"Impact: ${s5.cost_impact/1e6:+.2f}M")
    
    plot_results(
        s5.timeline_results,
        "S5: Regulatory Delay Timeline",
        "Months to Completion",
        baseline_median=baseline.median_timeline,
        save_path="s5_regulatory_timeline.png"
    )
    
    all_results.append({
        'scenario_name': s5.scenario_name,
        'median_timeline': s5.median_timeline,
        'median_cost': s5.median_cost,
        'timeline_impact': s5.timeline_impact,
        'cost_impact': s5.cost_impact,
        'success_rate': s5.success_rate
    })
    
    # --- 9. Scenario 6: Budget Cut ---
    print("\n" + "="*80)
    print("SCENARIO 6: 20% Budget Cut")
    print("="*80)
    
    s6 = runner.run_budget_cut(budget_cut_percent=0.2)
    if runner.baseline_result:
        print(f"Baseline Median Cost: ${runner.baseline_result.median_cost/1e6:.2f}M")
    if s6.budget_cap is not None:
        print(f"Budget Cap: ${s6.budget_cap/1e6:.2f}M")
    print(f"Success Rate: {s6.success_rate:.1f}%")

    all_results.append({
        'scenario_name': s6.scenario_name,
        'median_timeline': s6.median_timeline,
        'median_cost': s6.median_cost,
        'timeline_impact': s6.timeline_impact,
        'cost_impact': s6.cost_impact,
        'success_rate': s6.success_rate
    })
    
    # --- 10. Scenario 7: Increased Dropout ---
    print("\n" + "="*80)
    print("SCENARIO 7: 15% Increase in Site Dropout Rate")
    print("="*80)
    
    s7 = runner.run_increased_dropout(dropout_increase_percent=0.15)
    print(f"Median Timeline: {s7.median_timeline:.1f} months")
    print(f"Impact: {s7.timeline_impact:+.1f} months")
    print(f"Median Cost: ${s7.median_cost/1e6:.2f}M")
    print(f"Impact: ${s7.cost_impact/1e6:+.2f}M")
    
    plot_results(
        s7.timeline_results,
        "S7: Increased Dropout Timeline",
        "Months to Completion",
        baseline_median=baseline.median_timeline,
        save_path="s7_dropout_timeline.png"
    )
    
    all_results.append({
        'scenario_name': s7.scenario_name,
        'median_timeline': s7.median_timeline,
        'median_cost': s7.median_cost,
        'timeline_impact': s7.timeline_impact,
        'cost_impact': s7.cost_impact,
        'success_rate': s7.success_rate
    })
    
    # --- 11. Scenario 8: Supply Disruption ---
    print("\n" + "="*80)
    print("SCENARIO 8: 3-Month Manufacturing Shutdown")
    print("="*80)
    
    s8 = runner.run_supply_disruption(
        disruption_start_month=6,
        disruption_duration_months=3
    )
    print(f"Median Timeline: {s8.median_timeline:.1f} months")
    print(f"Impact: {s8.timeline_impact:+.1f} months")
    print(f"Median Cost: ${s8.median_cost/1e6:.2f}M")
    print(f"Impact: ${s8.cost_impact/1e6:+.2f}M")
    
    plot_results(
        s8.timeline_results,
        "S8: Supply Disruption Timeline",
        "Months to Completion",
        baseline_median=baseline.median_timeline,
        save_path="s8_supply_timeline.png"
    )
    
    all_results.append({
        'scenario_name': s8.scenario_name,
        'median_timeline': s8.median_timeline,
        'median_cost': s8.median_cost,
        'timeline_impact': s8.timeline_impact,
        'cost_impact': s8.cost_impact,
        'success_rate': s8.success_rate
    })
    
    # --- 12. Scenario 9: Demographics ---
    print("\n" + "="*80)
    print("SCENARIO 9: Increase Female Enrollment Requirement")
    print("="*80)
    print("This scenario cannot be modeled without patient demographic data.")
    
    # --- 13. Scenario 10: Seasonal Variation ---
    print("\n" + "="*80)
    print("SCENARIO 10: 50% Enrollment Drop in Europe in December")
    print("="*80)
    
    s10 = runner.run_seasonal_variation(
        months=[11],  # December (0-indexed)
        regions=['Europe'],
        multiplier=0.5
    )
    print(f"Median Timeline: {s10.median_timeline:.1f} months")
    print(f"Impact: {s10.timeline_impact:+.1f} months")
    print(f"Median Cost: ${s10.median_cost/1e6:.2f}M")
    print(f"Impact: ${s10.cost_impact/1e6:+.2f}M")
    
    plot_results(
        s10.timeline_results,
        "S10: Seasonal Variation Timeline",
        "Months to Completion",
        baseline_median=baseline.median_timeline,
        save_path="s10_seasonal_timeline.png"
    )
    
    all_results.append({
        'scenario_name': s10.scenario_name,
        'median_timeline': s10.median_timeline,
        'median_cost': s10.median_cost,
        'timeline_impact': s10.timeline_impact,
        'cost_impact': s10.cost_impact,
        'success_rate': s10.success_rate
    })
    
    # --- Generate Summary Report ---
    print("\n" + "="*80)
    print("SUMMARY REPORT")
    print("="*80)
    
    report = generate_summary_report(all_results)
    print(report)
    
    # Save to file
    with open('simulation_summary.txt', 'w') as f:
        f.write(report)
    print("\nSummary saved to: simulation_summary.txt")


if __name__ == '__main__':
    # Run with default data file
    run_all_scenarios()
