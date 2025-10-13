import logging
import uuid
import numpy as np
from typing import List, Optional
from pymoo.algorithms.soo.nonconvex.ga import GA
from pymoo.operators.sampling.rnd import BinaryRandomSampling
from pymoo.operators.crossover.ux import UniformCrossover
from pymoo.operators.mutation.bitflip import BitflipMutation
from pymoo.optimize import minimize
from pymoo.termination import get_termination

logger = logging.getLogger(__name__)

from backend.site_optimisation.models.site import Site
from backend.site_optimisation.models.optimization import (
    OptimizationConstraints, PortfolioCandidate, 
    PortfolioScores, PortfolioMetrics
)
from backend.site_optimisation.core.strategies import Strategy
from backend.site_optimisation.optimization.weighted_sum_problem import WeightedSumProblem
from backend.utils.config import Config


class WeightedSumOptimizer:
    """
    Portfolio optimizer using single-objective GA with weighted sum.
    
    This is a simpler, faster alternative to NSGA-II when you only need
    one solution per strategy. It combines all objectives into a single
    weighted sum during optimization (not after).
    """
    def __init__(self, sites: List[Site], constraints: OptimizationConstraints):
        self.sites = sites
        self.constraints = constraints
        logger.debug(f"WeightedSumOptimizer initialized")

    async def optimize_for_strategy(self, strategy: Strategy) -> Optional[PortfolioCandidate]:
        """
        Optimize portfolio for a specific strategy using single-objective GA.
        """
        print(f"-> Running weighted-sum optimization for strategy: {strategy.name}")

        # Get optimization configuration
        opt_config = Config.get_optimization_config()
        seed = opt_config['seed']
        np.random.seed(seed)

        logger.debug(f"Creating WeightedSumProblem for strategy '{strategy.name}'")
        problem = WeightedSumProblem(self.sites, self.constraints, strategy.weights)
        
        # Get algorithm parameters from config
        pop_size = opt_config['pop_size']
        mutation_prob = opt_config['mutation_prob']
        n_gen = opt_config['n_gen']

        # Use simple GA (single-objective) instead of NSGA-II
        algorithm = GA(
            pop_size=pop_size,
            sampling=BinaryRandomSampling(),
            crossover=UniformCrossover(),
            mutation=BitflipMutation(prob=mutation_prob),
            eliminate_duplicates=True
        )

        termination = get_termination("n_gen", n_gen)

        res = minimize(
            problem,
            algorithm,
            termination,
            seed=seed,
            verbose=False
        )

        if res.F is None or res.F.size == 0:
            print(f"  - No feasible solution found for {strategy.name}.")
            return None

        # For single-objective, res.X is the best solution, res.F is scalar
        best_individual_x = np.atleast_1d(res.X)
        selected_sites_indices = np.where(best_individual_x)[0]
        
        if len(selected_sites_indices) == 0:
            print(f"  - Best solution for {strategy.name} selected no sites.")
            return None

        selected_sites = [self.sites[i] for i in selected_sites_indices]
        
        # Create and return the portfolio candidate
        candidate = self.create_portfolio_candidate(strategy.name, selected_sites, strategy.color, problem)
        print(f"  - Best candidate found for {strategy.name} with {len(candidate.sites)} sites.")
        print(f"    Weighted sum objective: {float(res.F):.4f}")
        return candidate

    def create_portfolio_candidate(self, name: str, sites: List[Site], color: str, problem: WeightedSumProblem) -> PortfolioCandidate:
        """
        Create a portfolio candidate from a set of sites and calculate its scores.
        """
        metrics = problem._calculate_portfolio_metrics(sites)
        
        # Calculate scores based on normalized objectives
        timeline_score = 1 - problem._normalize(metrics.projected_lpi, problem.norm_bounds['timeline_min'], problem.norm_bounds['timeline_max'])
        cost_score = 1 - problem._normalize(metrics.cost_per_patient, problem.norm_bounds['cost_min'], problem.norm_bounds['cost_max'])
        quality_score = 1 - problem._normalize(metrics.risk_profile, problem.norm_bounds['risk_min'], problem.norm_bounds['risk_max'])
        diversity_score = problem._normalize(metrics.diversity_index, problem.norm_bounds['diversity_min'], problem.norm_bounds['diversity_max'])
        
        composite_score = np.average(
            [timeline_score, cost_score, quality_score, diversity_score],
            weights=[problem.weights.timeline, problem.weights.cost, problem.weights.quality, problem.weights.diversity]
        )

        scores = PortfolioScores(
            timeline=timeline_score,
            cost=cost_score,
            quality=quality_score,
            diversity=diversity_score,
            composite=composite_score
        )

        return PortfolioCandidate(
            id=str(uuid.uuid4()),
            name=name,
            sites=sites,
            scores=scores,
            metrics=metrics,
            color=color
        )
