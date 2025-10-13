"""
Demonstration of NSGA-II Pareto Front Modes

This script demonstrates the two modes of the NSGA-II optimizer:
1. Single solution mode (return_pareto_front=False) - Uses weighted sum to select best
2. Pareto front mode (return_pareto_front=True) - Returns all trade-off options
"""
import asyncio

from backend.site_optimisation.api.sites import get_sites
from backend.site_optimisation.models.optimization import OptimizationConstraints
from backend.site_optimisation.core.strategies import get_strategy_by_name
from backend.site_optimisation.optimization.optimizer import PortfolioOptimizer


async def main():
    print("=" * 80)
    print("NSGA-II Optimizer: Single Solution vs Pareto Front Mode")
    print("=" * 80)
    print()
    
    # Get sites from database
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
    
    # Use Speed-Optimized strategy for demo
    strategy = get_strategy_by_name("Speed-Optimized")
    
    if not strategy:
        print("Error: Strategy not found")
        return
    
    print(f"Using strategy: {strategy.name}")
    print(f"Weights: Timeline={strategy.weights.timeline}, Cost={strategy.weights.cost}, "
          f"Quality={strategy.weights.quality}, Diversity={strategy.weights.diversity}")
    print()
    
    # Initialize optimizer
    optimizer = PortfolioOptimizer(sites, constraints)
    
    # ========================================================================
    # MODE 1: Single Solution (Current Behavior)
    # ========================================================================
    print("=" * 80)
    print("MODE 1: Single Solution (return_pareto_front=False)")
    print("=" * 80)
    print()
    
    result_single = await optimizer.optimize_for_strategy(
        strategy, 
        return_pareto_front=False
    )
    
    if result_single:
        print()
        print("RESULT: Single Portfolio")
        print("-" * 80)
        print(f"Name:              {result_single.name}")
        print(f"Sites Selected:    {len(result_single.sites)}")
        print(f"Composite Score:   {result_single.scores.composite:.4f}")
        print()
        print("Individual Scores:")
        print(f"  Timeline:        {result_single.scores.timeline:.4f}")
        print(f"  Cost:            {result_single.scores.cost:.4f}")
        print(f"  Quality:         {result_single.scores.quality:.4f}")
        print(f"  Diversity:       {result_single.scores.diversity:.4f}")
        print()
        print("Raw Metrics:")
        print(f"  Timeline (LPI):  {result_single.metrics.projected_lpi:.2f} months")
        print(f"  Cost/patient:    ${result_single.metrics.cost_per_patient:,.2f}")
        print(f"  Risk Profile:    {result_single.metrics.risk_profile:.2f}%")
        print(f"  Diversity Index: {result_single.metrics.diversity_index:.4f}")
        print(f"  Enrollment Cap:  {result_single.metrics.enrollment_capacity}")
    
    print()
    print()
    
    # ========================================================================
    # MODE 2: Pareto Front (All Trade-off Options)
    # ========================================================================
    print("=" * 80)
    print("MODE 2: Pareto Front (return_pareto_front=True)")
    print("=" * 80)
    print()
    
    result_pareto = await optimizer.optimize_for_strategy(
        strategy,
        return_pareto_front=True
    )
    
    if result_pareto and isinstance(result_pareto, list):
        print()
        print(f"RESULT: {len(result_pareto)} Pareto-Optimal Portfolios")
        print("-" * 80)
        print()
        
        # Display summary table
        print(f"{'Option':<10} {'Sites':<8} {'Composite':<12} {'Timeline':<12} {'Cost':<12} {'Quality':<12} {'Diversity':<12}")
        print("-" * 88)
        
        for idx, candidate in enumerate(result_pareto[:10], 1):  # Show top 10
            print(f"{'#' + str(idx):<10} {len(candidate.sites):<8} "
                  f"{candidate.scores.composite:<12.4f} "
                  f"{candidate.scores.timeline:<12.4f} "
                  f"{candidate.scores.cost:<12.4f} "
                  f"{candidate.scores.quality:<12.4f} "
                  f"{candidate.scores.diversity:<12.4f}")
        
        if len(result_pareto) > 10:
            print(f"... and {len(result_pareto) - 10} more options")
        
        print()
        print("-" * 88)
        print()
        
        # Detailed view of top 3 options
        print("Detailed View of Top 3 Options:")
        print("=" * 80)
        
        for idx, candidate in enumerate(result_pareto[:3], 1):
            print()
            print(f"OPTION {idx}: {candidate.name}")
            print("-" * 80)
            print(f"Sites Selected:    {len(candidate.sites)}")
            print(f"Composite Score:   {candidate.scores.composite:.4f}")
            print()
            print("Individual Scores:")
            print(f"  Timeline:        {candidate.scores.timeline:.4f}")
            print(f"  Cost:            {candidate.scores.cost:.4f}")
            print(f"  Quality:         {candidate.scores.quality:.4f}")
            print(f"  Diversity:       {candidate.scores.diversity:.4f}")
            print()
            print("Raw Metrics:")
            print(f"  Timeline (LPI):  {candidate.metrics.projected_lpi:.2f} months")
            print(f"  Cost/patient:    ${candidate.metrics.cost_per_patient:,.2f}")
            print(f"  Risk Profile:    {candidate.metrics.risk_profile:.2f}%")
            print(f"  Diversity Index: {candidate.metrics.diversity_index:.4f}")
            print(f"  Enrollment Cap:  {candidate.metrics.enrollment_capacity}")
        
        print()
        print()
        
        # Analysis of trade-offs
        print("=" * 80)
        print("TRADE-OFF ANALYSIS")
        print("=" * 80)
        print()
        
        # Find extremes
        fastest = min(result_pareto, key=lambda c: c.metrics.projected_lpi)
        cheapest = min(result_pareto, key=lambda c: c.metrics.cost_per_patient)
        highest_quality = min(result_pareto, key=lambda c: c.metrics.risk_profile)
        most_diverse = max(result_pareto, key=lambda c: c.metrics.diversity_index)
        
        print(f"Fastest Timeline:    {fastest.metrics.projected_lpi:.2f} months "
              f"(but costs ${fastest.metrics.cost_per_patient:,.2f}/patient)")
        print(f"Cheapest:            ${cheapest.metrics.cost_per_patient:,.2f}/patient "
              f"(but takes {cheapest.metrics.projected_lpi:.2f} months)")
        print(f"Highest Quality:     {highest_quality.metrics.risk_profile:.2f}% risk "
              f"(costs ${highest_quality.metrics.cost_per_patient:,.2f}/patient, "
              f"{highest_quality.metrics.projected_lpi:.2f} months)")
        print(f"Most Diverse:        {most_diverse.metrics.diversity_index:.4f} diversity "
              f"({most_diverse.metrics.projected_lpi:.2f} months, "
              f"${most_diverse.metrics.cost_per_patient:,.2f}/patient)")
    
    print()
    print()
    print("=" * 80)
    print("COMPARISON")
    print("=" * 80)
    print()
    print("Single Solution Mode:")
    print("  ✓ Simple: Returns one 'best' portfolio based on strategy weights")
    print("  ✓ Fast decision: No need to choose from multiple options")
    print("  ✗ Limited: User doesn't see alternative trade-offs")
    print()
    print("Pareto Front Mode:")
    print("  ✓ Comprehensive: Shows all non-dominated trade-off options")
    print("  ✓ Flexible: User can choose based on their specific needs")
    print("  ✓ Transparent: User sees the full range of possibilities")
    print("  ✗ Requires decision: User must choose from multiple options")
    print()
    print("RECOMMENDATION:")
    print("  Use Pareto Front mode for UI to give users decision-making power!")


if __name__ == "__main__":
    asyncio.run(main())
