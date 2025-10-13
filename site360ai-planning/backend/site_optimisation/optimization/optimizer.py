import logging
import uuid
import numpy as np
from typing import List, Optional, Union
from pymoo.algorithms.moo.nsga2 import NSGA2
from pymoo.operators.sampling.rnd import BinaryRandomSampling
from pymoo.operators.crossover.ux import UniformCrossover
from pymoo.operators.mutation.bitflip import BitflipMutation
from pymoo.optimize import minimize
from pymoo.termination import get_termination

logger = logging.getLogger(__name__)

from backend.site_optimisation.models.site import Site
from backend.site_optimisation.models.optimization import (
    OptimizationConstraints, PortfolioCandidate, 
    PortfolioScores, PortfolioMetrics, Chromosome
)
from backend.site_optimisation.core.strategies import Strategy
from backend.site_optimisation.optimization.problem import PortfolioOptimizationProblem
from backend.utils.config import Config


class PortfolioOptimizer:
    """
    Portfolio optimizer using the NSGA-II genetic algorithm from pymoo.
    """
    def __init__(self, sites: List[Site], constraints: OptimizationConstraints):
        self.sites = sites
        self.constraints = constraints
        logger.debug(f"PortfolioOptimizer initialized")

    async def optimize_for_strategy(
        self, 
        strategy: Strategy, 
        return_pareto_front: bool = False
    ) -> Union[PortfolioCandidate, List[PortfolioCandidate], None]:
        """
        Optimize portfolio for a specific strategy using pymoo.
        
        Args:
            strategy: The optimization strategy with weights
            return_pareto_front: If True, returns all Pareto-optimal solutions.
                               If False, returns single best solution using weighted sum.
        
        Returns:
            Single PortfolioCandidate if return_pareto_front=False,
            List of PortfolioCandidates if return_pareto_front=True,
            None if no feasible solution found.
        """
        print(f"-> Running optimization for strategy: {strategy.name}")

        # Get optimization configuration
        opt_config = Config.get_optimization_config()
        seed = opt_config['seed']
        np.random.seed(seed)

        logger.debug(f"Creating PortfolioOptimizationProblem for strategy '{strategy.name}'")
        problem = PortfolioOptimizationProblem(self.sites, self.constraints, strategy.weights)
        
        # Get algorithm parameters from config
        pop_size = opt_config['pop_size']
        mutation_prob = opt_config['mutation_prob']
        n_gen = opt_config['n_gen']

        algorithm = NSGA2(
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

        if res.F is None or len(res.F) == 0:
            print(f"  - No feasible solution found for {strategy.name}.")
            return None

        # Return entire Pareto front if requested
        if return_pareto_front:
            return self._create_pareto_front_candidates(res, strategy, problem)

        # Otherwise, select best candidate from Pareto front using weighted sum
        logger.debug(f"Selecting best from Pareto front of {len(res.F)} solutions")
        weights = np.array([
            strategy.weights.timeline,
            strategy.weights.cost,
            strategy.weights.quality,
            strategy.weights.diversity
        ])
        normalized_objectives = res.F
        weighted_sums = np.sum(normalized_objectives * weights, axis=1)
        best_solution_index = int(np.argmin(weighted_sums))
        logger.debug(f"Best solution index: {best_solution_index}, weighted_sum: {weighted_sums[best_solution_index]:.4f}")
        
        best_individual_x = res.X[best_solution_index]
        # Ensure best_individual_x is at least 1D
        best_individual_x = np.atleast_1d(best_individual_x)
        selected_sites_indices = np.where(best_individual_x)[0]
        
        if len(selected_sites_indices) == 0:
            print(f"  - Best solution for {strategy.name} selected no sites.")
            return None

        selected_sites = [self.sites[i] for i in selected_sites_indices]

        # populate Chromosome with final optimization values
        best_individual = res.pop[best_solution_index]
        
        # Calculate fitness and objectives (in NSGA-II minimization format)
        fitness = weighted_sums[best_solution_index]
        objectives = {
            "timeline": best_individual.F[0],  # Minimization format: lower = better
            "cost": best_individual.F[1],      # Minimization format: lower = better
            "quality": best_individual.F[2],   # Minimization format: lower = better
            "diversity": best_individual.F[3]  # Minimization format: lower = better
        }
        logger.debug(f"Final fitness={fitness:.4f}, objectives={objectives}")
        
        final_chromosome = Chromosome(
            site_indices=selected_sites_indices.tolist(),
            fitness=fitness,
            objectives=objectives,
            constraint_violations=int(best_individual.CV[0]) if best_individual.CV is not None and len(best_individual.CV) > 0 else 0,
            rank=best_individual.get("rank"),
            crowding_distance=best_individual.get("crowding")
        )
        
        # create and return the portfolio candidate
        candidate = self.create_portfolio_candidate(strategy.name, selected_sites, strategy.color, problem)
        print(f"  - Best candidate found for {strategy.name} with {len(candidate.sites)} sites.")
        return candidate

    def create_portfolio_candidate(self, name: str, sites: List[Site], color: str, problem: PortfolioOptimizationProblem) -> PortfolioCandidate:
        """
        Create a portfolio candidate from a set of sites and calculate its scores.
        """
        metrics = problem._calculate_portfolio_metrics(sites)
        
        # calculate scores based on normalized objectives
        timeline_score = 1 - problem._normalize(metrics.projected_lpi, problem.norm_bounds['timeline_min'], problem.norm_bounds['timeline_max'])
        cost_score = 1 - problem._normalize(metrics.cost_per_patient, problem.norm_bounds['cost_min'], problem.norm_bounds['cost_max'])
        quality_score = 1- problem._normalize(metrics.risk_profile, problem.norm_bounds['risk_min'], problem.norm_bounds['risk_max'])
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

    def _create_pareto_front_candidates(
        self, 
        res, 
        strategy: Strategy, 
        problem
    ) -> List[PortfolioCandidate]:
        """
        Create portfolio candidates from all solutions in the Pareto front.
        
        Args:
            res: Optimization result from pymoo
            strategy: The optimization strategy
            problem: The optimization problem instance
        
        Returns:
            List of PortfolioCandidate objects representing the Pareto front
        """
        candidates = []
        pareto_size = len(res.F)
        
        logger.debug(f"Creating {pareto_size} Pareto front candidates for {strategy.name}")
        print(f"  - Found {pareto_size} Pareto-optimal solutions for {strategy.name}")
        
        for idx in range(pareto_size):
            individual_x = res.X[idx]
            individual_x = np.atleast_1d(individual_x)
            selected_sites_indices = np.where(individual_x)[0]
            
            if len(selected_sites_indices) == 0:
                continue  # Skip empty solutions
            
            selected_sites = [self.sites[i] for i in selected_sites_indices]
            
            # Create candidate with indexed name
            candidate_name = f"{strategy.name} (Option {idx + 1})"
            candidate = self.create_portfolio_candidate(
                candidate_name,
                selected_sites,
                strategy.color,
                problem
            )
            candidates.append(candidate)
        
        # Sort candidates by composite score (descending)
        candidates.sort(key=lambda c: c.scores.composite, reverse=True)
        
        # Re-number after sorting
        for idx, candidate in enumerate(candidates):
            candidate.name = f"{strategy.name} (Option {idx + 1})"
        
        print(f"  - Returning {len(candidates)} valid Pareto-optimal portfolios")
        return candidates
