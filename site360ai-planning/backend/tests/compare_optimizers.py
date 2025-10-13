"""
Compare NSGA-II vs Weighted Sum Optimizer

This script runs both optimization approaches side by side to compare:
- Execution time
- Solution quality
- Final portfolio characteristics
"""
import asyncio
import time
from typing import List
import sys
import os

# Add project root to path to allow imports from 'backend'
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..')))

# Use the API-level import to avoid circular imports
from backend.site_optimisation.api.sites import get_sites
from backend.site_optimisation.models.optimization import OptimizationConstraints
from backend.site_optimisation.core.strategies import get_all_strategies
from backend.site_optimisation.optimization.optimizer import PortfolioOptimizer
from backend.site_optimisation.optimization.weighted_sum_optimizer import WeightedSumOptimizer


async def main():
    print("=" * 80)
    print("NSGA-II vs Weighted Sum Optimizer Comparison")
    print("=" * 80)
    print()
    
    # Get sites from database (not async)
    print("Loading sites from database...")
    sites = get_sites()
    print(f"✓ Loaded {len(sites)} sites")
    print()
    
    # Define constraints
    constraints = OptimizationConstraints(
        target_enrollment=590,
        max_cost_per_patient=55000,
        max_timeline_months=28,
        min_diversity_score=0.15,
        max_quality_risk_percentile=25
    )

    print("\nUsing the following constraints:")
    print(f"  - Target Enrollment: {constraints.target_enrollment}")
    print(f"  - Max Cost/Patient: ${constraints.max_cost_per_patient:,.0f}")
    print(f"  - Max Timeline: {constraints.max_timeline_months} months")
    print(f"  - Min Diversity Score: {constraints.min_diversity_score}")
    print(f"  - Max Quality Risk: {constraints.max_quality_risk_percentile}th percentile")
    print()
    
    # Get all strategies
    strategies = get_all_strategies()
    print(f"Testing {len(strategies)} strategies:")
    for s in strategies:
        print(f"  - {s.name}")
    print()
    
    # Initialize both optimizers
    nsga2_optimizer = PortfolioOptimizer(sites, constraints)
    weighted_sum_optimizer = WeightedSumOptimizer(sites, constraints)
    
    # Results storage
    results = []
    
    print("-" * 80)
    print("Running Optimizations...")
    print("-" * 80)
    print()
    
    for strategy in strategies:
        print(f"\n{'=' * 60}")
        print(f"Strategy: {strategy.name}")
        print(f"{'=' * 60}")
        
        # Run NSGA-II
        print("\n[1] Running NSGA-II (Multi-Objective)...")
        start_time = time.time()
        nsga2_result = await nsga2_optimizer.optimize_for_strategy(strategy)
        nsga2_time = time.time() - start_time
        
        # Run Weighted Sum
        print("\n[2] Running Weighted Sum (Single-Objective)...")
        start_time = time.time()
        ws_result = await weighted_sum_optimizer.optimize_for_strategy(strategy)
        ws_time = time.time() - start_time
        
        # Compare results
        if nsga2_result and ws_result:
            print(f"\n{'─' * 60}")
            print("COMPARISON RESULTS")
            print(f"{'─' * 60}")
            
            print(f"\n{'Method':<25} {'Time (s)':<12} {'Sites':<8} {'Composite Score':<15}")
            print("-" * 60)
            print(f"{'NSGA-II':<25} {nsga2_time:<12.3f} {len(nsga2_result.sites):<8} {nsga2_result.scores.composite:<15.4f}")
            print(f"{'Weighted Sum':<25} {ws_time:<12.3f} {len(ws_result.sites):<8} {ws_result.scores.composite:<15.4f}")
            print(f"{'Speedup':<25} {nsga2_time/ws_time:<12.2f}x")
            
            print(f"\n{'Metric':<20} {'NSGA-II':<15} {'Weighted Sum':<15} {'Difference':<15}")
            print("-" * 65)
            print(f"{'Timeline Score':<20} {nsga2_result.scores.timeline:<15.4f} {ws_result.scores.timeline:<15.4f} {abs(nsga2_result.scores.timeline - ws_result.scores.timeline):<15.4f}")
            print(f"{'Cost Score':<20} {nsga2_result.scores.cost:<15.4f} {ws_result.scores.cost:<15.4f} {abs(nsga2_result.scores.cost - ws_result.scores.cost):<15.4f}")
            print(f"{'Quality Score':<20} {nsga2_result.scores.quality:<15.4f} {ws_result.scores.quality:<15.4f} {abs(nsga2_result.scores.quality - ws_result.scores.quality):<15.4f}")
            print(f"{'Diversity Score':<20} {nsga2_result.scores.diversity:<15.4f} {ws_result.scores.diversity:<15.4f} {abs(nsga2_result.scores.diversity - ws_result.scores.diversity):<15.4f}")
            
            print(f"\n{'Raw Metrics':<20} {'NSGA-II':<15} {'Weighted Sum':<15}")
            print("-" * 50)
            print(f"{'Timeline (months)':<20} {nsga2_result.metrics.projected_lpi:<15.2f} {ws_result.metrics.projected_lpi:<15.2f}")
            print(f"{'Cost/patient ($)':<20} {nsga2_result.metrics.cost_per_patient:<15.2f} {ws_result.metrics.cost_per_patient:<15.2f}")
            print(f"{'Risk Profile (%)':<20} {nsga2_result.metrics.risk_profile:<15.2f} {ws_result.metrics.risk_profile:<15.2f}")
            print(f"{'Diversity Index':<20} {nsga2_result.metrics.diversity_index:<15.4f} {ws_result.metrics.diversity_index:<15.4f}")
            print(f"{'Enrollment Cap.':<20} {nsga2_result.metrics.enrollment_capacity:<15} {ws_result.metrics.enrollment_capacity:<15}")
            
            results.append({
                'strategy': strategy.name,
                'nsga2_time': nsga2_time,
                'ws_time': ws_time,
                'speedup': nsga2_time / ws_time,
                'nsga2_composite': nsga2_result.scores.composite,
                'ws_composite': ws_result.scores.composite,
                'composite_diff': abs(nsga2_result.scores.composite - ws_result.scores.composite)
            })
    
    # Overall summary
    print("\n" + "=" * 80)
    print("OVERALL SUMMARY")
    print("=" * 80)
    
    if results:
        avg_speedup = sum(r['speedup'] for r in results) / len(results)
        avg_composite_diff = sum(r['composite_diff'] for r in results) / len(results)
        total_nsga2_time = sum(r['nsga2_time'] for r in results)
        total_ws_time = sum(r['ws_time'] for r in results)
        
        print(f"\nTotal Execution Time:")
        print(f"  NSGA-II:       {total_nsga2_time:.2f}s")
        print(f"  Weighted Sum:  {total_ws_time:.2f}s")
        print(f"  Time Saved:    {total_nsga2_time - total_ws_time:.2f}s ({(1 - total_ws_time/total_nsga2_time)*100:.1f}%)")
        print(f"\nAverage Speedup:             {avg_speedup:.2f}x")
        print(f"Average Composite Score Diff: {avg_composite_diff:.4f}")
        
        print("\n" + "─" * 80)
        print("CONCLUSION:")
        print("─" * 80)
        if avg_composite_diff < 0.05:
            print("✓ Solutions are very similar (< 5% difference)")
        else:
            print("⚠ Solutions have notable differences (> 5%)")
        
        if avg_speedup > 1.2:
            print(f"✓ Weighted Sum is significantly faster ({avg_speedup:.1f}x speedup)")
        else:
            print(f"≈ Both methods have similar performance")
        
        print("\nRECOMMENDATION:")
        if avg_composite_diff < 0.05 and avg_speedup > 1.2:
            print("→ Use Weighted Sum optimizer for production (faster, same quality)")
        elif avg_speedup > 2.0:
            print("→ Consider Weighted Sum for better performance, but verify solution quality")
        else:
            print("→ Current NSGA-II is fine, or consider returning full Pareto front")


if __name__ == "__main__":
    asyncio.run(main())
