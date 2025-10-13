import asyncio
import logging
from typing import List

logger = logging.getLogger(__name__)

from backend.site_optimisation.models.site import Site
from backend.site_optimisation.models.optimization import OptimizationConstraints, PortfolioCandidate
from backend.site_optimisation.core.strategies import get_all_strategies, Strategy
from backend.site_optimisation.optimization.optimizer import PortfolioOptimizer


def satisfies_constraints(portfolio: PortfolioCandidate, constraints: OptimizationConstraints) -> bool:
    """
    Check if a portfolio candidate satisfies all operational constraints.
    """
    metrics = portfolio.metrics
    
    if constraints.max_cost_per_patient and metrics.cost_per_patient > constraints.max_cost_per_patient:
        return False
    if constraints.max_timeline_months and metrics.projected_lpi > constraints.max_timeline_months:
        return False
    if constraints.min_diversity_score and metrics.diversity_index < constraints.min_diversity_score:
        return False
    if constraints.max_quality_risk_percentile and metrics.risk_profile > constraints.max_quality_risk_percentile:
        return False
    if constraints.target_enrollment and metrics.enrollment_capacity < constraints.target_enrollment:
        return False
        
    return True


async def run_optimizations(
    sites: List[Site], 
    constraints: OptimizationConstraints
) -> List[PortfolioCandidate]:
    """
    Generates and validates portfolios for each defined strategy.
    
    Runs NSGA-II once to generate the Pareto front, then applies each strategy's
    weights to select the best solution from the same Pareto front.
    
    Args:
        sites: List of available sites
        constraints: Optimization constraints
    
    Returns:
        List of portfolio candidates, one per strategy
    """
    print(f"--- Running Portfolio Optimization ---")
    
    # Create optimizer with base constraints
    optimizer = PortfolioOptimizer(sites=sites, constraints=constraints)
    
    # Create a neutral strategy for unbiased Pareto front generation
    # NOTE: These weights (1.0, 1.0, 1.0, 1.0) are NOT used by NSGA-II during optimization!
    # NSGA-II finds the Pareto front using non-dominated sorting and crowding distance.
    # The weights here are just placeholder values required by the Strategy class.
    # Equal weights mean we're not biasing toward any objective.
    from backend.site_optimisation.models.optimization import OptimizationWeights
    neutral_strategy = Strategy(
        name="Multi-Objective",
        weights=OptimizationWeights(timeline=1.0, cost=1.0, quality=1.0, diversity=1.0),
        color="#000000"
    )
    
    # Run NSGA-II once to get the full Pareto front
    # This finds ALL non-dominated solutions regardless of weights
    print("Running NSGA-II to find Pareto front (weights not used in optimization)...")
    pareto_front = await optimizer.optimize_for_strategy(
        neutral_strategy,
        return_pareto_front=True
    )
    
    if not pareto_front or not isinstance(pareto_front, list):
        print("No feasible Pareto front found.")
        return []
    
    print(f"✓ Found {len(pareto_front)} Pareto-optimal solutions")
    print(f"Now applying each strategy's weights to select best from Pareto front...\n")
    
    # Apply each strategy's weights to select from the same Pareto front
    strategy_portfolios = []
    
    for strategy in get_all_strategies():
        print(f"  Applying {strategy.name} weights...")
        
        # Adjust constraints for specific strategies if needed
        strategy_constraints = constraints
        if strategy.name in ['Quality-Focused', 'Hybrid-Speed-Quality']:
            strategy_constraints = constraints.model_copy(update={'max_cost_per_patient': 65000})
        
        # Select best candidate from Pareto front using strategy weights
        best_candidate = _select_best_from_pareto_front(pareto_front, strategy)
        
        if best_candidate and satisfies_constraints(best_candidate, strategy_constraints):
            strategy_portfolios.append(best_candidate)
            print(f"    ✓ Selected portfolio with {len(best_candidate.sites)} sites (composite score: {best_candidate.scores.composite:.4f})")
        elif best_candidate:
            print(f"    ✗ Candidate did not meet constraints")
    
    print(f"\n--- Optimization Complete: {len(strategy_portfolios)} strategies satisfied ---\n")
    return strategy_portfolios


def _select_best_from_pareto_front(pareto_front: List[PortfolioCandidate], strategy: Strategy) -> PortfolioCandidate:
    """
    Select the best candidate from Pareto front using strategy weights.
    
    Uses weighted sum of normalized scores to find the solution that best
    matches the strategy's preferences.
    
    Args:
        pareto_front: List of Pareto-optimal portfolio candidates
        strategy: Strategy with weight preferences
    
    Returns:
        Best matching portfolio candidate
    """
    import numpy as np
    
    # Extract scores from all candidates
    scores = np.array([
        [
            1 - candidate.scores.timeline,   # Convert to minimization (lower score = faster)
            1 - candidate.scores.cost,       # Convert to minimization (lower score = cheaper)
            1 - candidate.scores.quality,    # Convert to minimization (lower score = lower risk)
            1 - candidate.scores.diversity   # Convert to minimization (lower score = more diverse)
        ]
        for candidate in pareto_front
    ])
    
    # Apply strategy weights
    weights = np.array([
        strategy.weights.timeline,
        strategy.weights.cost,
        strategy.weights.quality,
        strategy.weights.diversity
    ])
    
    # Calculate weighted sum for each candidate
    weighted_sums = np.sum(scores * weights, axis=1)
    
    # Select candidate with minimum weighted sum
    best_idx = int(np.argmin(weighted_sums))
    best_candidate = pareto_front[best_idx]
    
    # Create a copy with updated name and color
    from copy import deepcopy
    result = deepcopy(best_candidate)
    result.name = strategy.name
    result.color = strategy.color
    
    return result
