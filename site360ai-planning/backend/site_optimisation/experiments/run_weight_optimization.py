"""
Script to run weight optimization experiments

Usage:
    python -m backend.site_optimisation.experiments.run_weight_optimization

Options:
    --trials N       Number of optimization trials per strategy (default: 30)
    --strategy NAME  Optimize only this strategy (default: all)
    --output FILE    Output JSON file path (default: optimization_results.json)
"""

import asyncio
import argparse
import sys
from pathlib import Path

from backend.site_optimisation.experiments.weight_optimizer import WeightOptimizer
from backend.site_optimisation.experiments.strategies_updater import update_strategies_file, generate_update_summary
from backend.site_optimisation.models.optimization import OptimizationConstraints
from backend.site_optimisation.api.sites import get_sites
from backend.site_optimisation.config import settings


# Current baseline weights from strategies.py
BASELINE_WEIGHTS = {
    "Speed-Optimized": {
        'timeline': 3.0,
        'cost': 1.0,
        'quality': 1.0,
        'diversity': 1.0
    },
    "Cost-Optimized": {
        'timeline': 1.0,
        'cost': 3.0,
        'quality': 1.0,
        'diversity': 1.0
    },
    "Quality-Focused": {
        'timeline': 1.0,
        'cost': 1.0,
        'quality': 3.0,
        'diversity': 1.0
    },
    "Diversity-Maximized": {
        'timeline': 1.0,
        'cost': 1.0,
        'quality': 1.0,
        'diversity': 3.0
    },
    "Balanced": {
        'timeline': 1.0,
        'cost': 1.0,
        'quality': 1.0,
        'diversity': 1.0
    },
    "Hybrid-Speed-Quality": {
        'timeline': 2.5,
        'cost': 0.5,
        'quality': 2.5,
        'diversity': 1.0
    },
    "Hybrid-Cost-Diversity": {
        'timeline': 0.5,
        'cost': 2.5,
        'quality': 1.0,
        'diversity': 2.5
    },
}


async def main():
    """Run weight optimization"""
    parser = argparse.ArgumentParser(description='Optimize strategy weights using Bayesian Optimization')
    parser.add_argument('--trials', type=int, default=None, help='Number of trials per strategy (default: from config)')
    parser.add_argument('--strategy', type=str, default=None, help='Specific strategy to optimize')
    parser.add_argument('--output', type=str, default='optimization_results.json', help='Output file path')
    parser.add_argument('--auto-update', action='store_true', help='Automatically update strategies.py with results')
    parser.add_argument('--no-backup', action='store_true', help='Skip creating backup when auto-updating')
    
    args = parser.parse_args()
    
    # Load configuration from .env
    experiment_config = settings.get_experiment_config()
    constraint_config = settings.get_experiment_constraints()
    
    # Use command-line args or fall back to config
    n_trials = args.trials if args.trials is not None else experiment_config['n_trials']
    auto_update = args.auto_update or experiment_config['auto_update_strategies']
    
    print("="*100)
    print("STRATEGY WEIGHT OPTIMIZATION EXPERIMENT")
    print("="*100)
    print(f"Configuration:")
    print(f"  - Trials per strategy: {n_trials}")
    print(f"  - Strategy filter: {args.strategy if args.strategy else 'All strategies'}")
    print(f"  - Output file: {args.output}")
    print(f"  - Auto-update strategies.py: {auto_update}")
    print(f"  - Create backup: {not args.no_backup}")
    print("="*100 + "\n")
    
    # Load sites
    print("Loading sites from database...")
    sites = get_sites()  # Already returns List[Site]
    print(f"Loaded {len(sites)} sites\n")
    
    # Load constraints from config
    print("Loading constraints from configuration...")
    constraints = OptimizationConstraints(**constraint_config)
    
    print(f"Constraints loaded from .env:")
    print(f"  - Max cost per patient: ${constraints.max_cost_per_patient:,.2f}")
    print(f"  - Max timeline (months): {constraints.max_timeline_months}")
    print(f"  - Min diversity score: {constraints.min_diversity_score}")
    print(f"  - Max quality risk percentile: {constraints.max_quality_risk_percentile}")
    print(f"  - Target enrollment: {constraints.target_enrollment}\n")
    
    # Create optimizer
    optimizer = WeightOptimizer(
        sites=sites,
        constraints=constraints,
        n_trials=n_trials
    )
    
    # Filter strategies if specified
    baseline_strategies = BASELINE_WEIGHTS
    if args.strategy:
        if args.strategy not in BASELINE_WEIGHTS:
            print(f"Error: Unknown strategy '{args.strategy}'")
            print(f"Available strategies: {', '.join(BASELINE_WEIGHTS.keys())}")
            sys.exit(1)
        baseline_strategies = {args.strategy: BASELINE_WEIGHTS[args.strategy]}
    
    # Run optimization
    results = await optimizer.optimize_all_strategies(baseline_strategies)
    
    # Print summary
    WeightOptimizer.print_summary(results)
    
    # Save results
    WeightOptimizer.save_results(results, args.output)
    
    # Auto-update strategies.py if enabled
    if auto_update:
        print("\n" + "="*100)
        print("AUTO-UPDATING strategies.py")
        print("="*100 + "\n")
        
        # Print update summary
        print(generate_update_summary(results))
        
        # Perform update
        success = update_strategies_file(
            results,
            create_backup=not args.no_backup
        )
        
        if success:
            print("\n✅ strategies.py has been updated with optimized weights!")
            print("   Restart your application to use the new weights.\n")
        else:
            print("\n❌ Failed to update strategies.py")
            print("   Please check the logs and update manually if needed.\n")
    else:
        # Print recommendation for manual update
        print("\n" + "="*100)
        print("RECOMMENDED WEIGHTS FOR strategies.py")
        print("="*100)
        for result in results:
            w = result.best_weights
            print(f"\n{result.strategy_name}:")
            print(f"    weights=OptimizationWeights(")
            print(f"        timeline={w['timeline']:.2f},")
            print(f"        cost={w['cost']:.2f},")
            print(f"        quality={w['quality']:.2f},")
            print(f"        diversity={w['diversity']:.2f}")
            print(f"    ),")
        print("\n" + "="*100)
        print("\n💡 Tip: Use --auto-update flag to automatically update strategies.py")
        print("   Or set EXPERIMENT_AUTO_UPDATE_STRATEGIES=true in .env\n")


if __name__ == "__main__":
    asyncio.run(main())
