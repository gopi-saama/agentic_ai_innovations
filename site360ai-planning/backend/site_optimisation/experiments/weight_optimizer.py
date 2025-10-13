"""
Weight Optimizer using Bayesian Optimization (Optuna)

This module finds empirically optimal weights for each optimization strategy
by testing different weight combinations and measuring actual portfolio outcomes.

Each strategy is optimized for its specific goal:
- Speed-Optimized: Minimize projected_lpi (timeline)
- Cost-Optimized: Minimize cost_per_patient
- Quality-Focused: Minimize risk_profile
- Diversity-Maximized: Maximize diversity_index
- Balanced: Maximize composite score
"""

import asyncio
import logging
from typing import Dict, List, Optional
from dataclasses import dataclass
import optuna
from optuna.samplers import TPESampler
import json
from pathlib import Path
from datetime import datetime

from backend.site_optimisation.models.site import Site
from backend.site_optimisation.models.optimization import (
    OptimizationConstraints, OptimizationWeights
)
from backend.site_optimisation.optimization.optimizer import PortfolioOptimizer
from backend.site_optimisation.core.strategies import Strategy


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


@dataclass
class StrategyObjective:
    """Defines what metric each strategy should optimize"""
    name: str
    primary_metric: str  # 'projected_lpi', 'cost_per_patient', 'risk_profile', 'diversity_index', 'composite'
    minimize: bool  # True to minimize, False to maximize
    description: str


# Define optimization objectives for each strategy
STRATEGY_OBJECTIVES = {
    "Speed-Optimized": StrategyObjective(
        name="Speed-Optimized",
        primary_metric="projected_lpi",
        minimize=True,
        description="Minimize timeline (projected LPI)"
    ),
    "Cost-Optimized": StrategyObjective(
        name="Cost-Optimized",
        primary_metric="cost_per_patient",
        minimize=True,
        description="Minimize cost per patient"
    ),
    "Quality-Focused": StrategyObjective(
        name="Quality-Focused",
        primary_metric="risk_profile",
        minimize=True,
        description="Minimize risk profile"
    ),
    "Diversity-Maximized": StrategyObjective(
        name="Diversity-Maximized",
        primary_metric="diversity_index",
        minimize=False,
        description="Maximize diversity index"
    ),
    "Balanced": StrategyObjective(
        name="Balanced",
        primary_metric="composite",
        minimize=False,
        description="Maximize composite score (all objectives balanced)"
    ),
    "Hybrid-Speed-Quality": StrategyObjective(
        name="Hybrid-Speed-Quality",
        primary_metric="speed_quality_hybrid",
        minimize=True,
        description="Optimize both timeline and quality (minimize combined score)"
    ),
    "Hybrid-Cost-Diversity": StrategyObjective(
        name="Hybrid-Cost-Diversity",
        primary_metric="cost_diversity_hybrid",
        minimize=True,
        description="Optimize both cost and diversity (minimize cost while maximizing diversity)"
    ),
}


@dataclass
class OptimizationResult:
    """Results from weight optimization"""
    strategy_name: str
    best_weights: Dict[str, float]
    best_metric_value: float
    improvement_percentage: float
    baseline_weights: Dict[str, float]
    baseline_metric_value: float
    n_trials: int
    timestamp: str


class WeightOptimizer:
    """Optimizes strategy weights using Bayesian Optimization"""
    
    def __init__(
        self,
        sites: List[Site],
        constraints: OptimizationConstraints,
        n_trials: int = 30,
        weight_min: float = 0.5,
        weight_max: float = 5.0
    ):
        """
        Args:
            sites: List of available sites
            constraints: Optimization constraints
            n_trials: Number of Bayesian optimization trials per strategy
            weight_min: Minimum value for weights
            weight_max: Maximum value for weights
        """
        self.sites = sites
        self.constraints = constraints
        self.n_trials = n_trials
        self.weight_min = weight_min
        self.weight_max = weight_max
        
    async def optimize_strategy_weights(
        self,
        strategy_name: str,
        baseline_weights: Dict[str, float],
        objective: StrategyObjective
    ) -> OptimizationResult:
        """
        Find optimal weights for a specific strategy using Bayesian Optimization.
        
        Args:
            strategy_name: Name of the strategy to optimize
            baseline_weights: Current weights to compare against
            objective: Optimization objective for this strategy
            
        Returns:
            OptimizationResult with best weights and metrics
        """
        logger.info(f"\n{'='*80}")
        logger.info(f"Optimizing weights for: {strategy_name}")
        logger.info(f"Objective: {objective.description}")
        logger.info(f"Baseline weights: {baseline_weights}")
        logger.info(f"{'='*80}\n")
        
        # Get baseline performance
        baseline_metric = await self._evaluate_weights(baseline_weights, objective)
        logger.info(f"Baseline {objective.primary_metric}: {baseline_metric:.4f}")
        
        # Create Optuna study
        direction = "minimize" if objective.minimize else "maximize"
        study = optuna.create_study(
            direction=direction,
            sampler=TPESampler(seed=42)
        )
        
        # Define objective function for Optuna
        async def objective_function(trial):
            # Suggest weights for each dimension
            weights = {
                'timeline': trial.suggest_float('timeline', self.weight_min, self.weight_max),
                'cost': trial.suggest_float('cost', self.weight_min, self.weight_max),
                'quality': trial.suggest_float('quality', self.weight_min, self.weight_max),
                'diversity': trial.suggest_float('diversity', self.weight_min, self.weight_max),
            }
            
            # Evaluate these weights
            metric_value = await self._evaluate_weights(weights, objective)
            
            logger.info(
                f"Trial {trial.number + 1}/{self.n_trials}: "
                f"Weights={weights} -> {objective.primary_metric}={metric_value:.4f}"
            )
            
            return metric_value
        
        # Run optimization trials
        logger.info(f"Starting {self.n_trials} Bayesian optimization trials...\n")
        
        for trial_num in range(self.n_trials):
            trial = study.ask()
            # Run async objective function
            value = await objective_function(trial)
            study.tell(trial, value)
        
        # Get best weights
        best_weights = study.best_params
        best_metric = study.best_value
        
        # Calculate improvement
        if objective.minimize:
            improvement = ((baseline_metric - best_metric) / baseline_metric) * 100
        else:
            improvement = ((best_metric - baseline_metric) / baseline_metric) * 100
        
        logger.info(f"\n{'='*80}")
        logger.info(f"Optimization Complete for {strategy_name}")
        logger.info(f"Best weights: {best_weights}")
        logger.info(f"Best {objective.primary_metric}: {best_metric:.4f}")
        logger.info(f"Baseline {objective.primary_metric}: {baseline_metric:.4f}")
        logger.info(f"Improvement: {improvement:+.2f}%")
        logger.info(f"{'='*80}\n")
        
        return OptimizationResult(
            strategy_name=strategy_name,
            best_weights=best_weights,
            best_metric_value=best_metric,
            improvement_percentage=improvement,
            baseline_weights=baseline_weights,
            baseline_metric_value=baseline_metric,
            n_trials=self.n_trials,
            timestamp=datetime.now().isoformat()
        )
    
    async def _evaluate_weights(
        self,
        weights: Dict[str, float],
        objective: StrategyObjective
    ) -> float:
        """
        Evaluate a set of weights by running optimization and measuring the objective metric.
        
        Args:
            weights: Weight values to test
            objective: Objective defining what to measure
            
        Returns:
            Value of the primary metric for this weight configuration
        """
        # Create temporary strategy with these weights
        temp_strategy = Strategy(
            name=objective.name,
            weights=OptimizationWeights(**weights),
            color="#000000"
        )
        
        # Run optimization in multi-objective mode
        # Weights are used for final candidate selection from the Pareto front
        logging.debug(f"[WeightOptimizer] Creating PortfolioOptimizer for objective: {objective.name}")
        optimizer = PortfolioOptimizer(self.sites, self.constraints)
        portfolio = await optimizer.optimize_for_strategy(temp_strategy)
        
        if portfolio is None:
            # No feasible solution found - return worst possible value
            return float('inf') if objective.minimize else float('-inf')
        
        # Extract the primary metric
        if objective.primary_metric == 'composite':
            metric_value = portfolio.scores.composite
        elif objective.primary_metric == 'speed_quality_hybrid':
            # Hybrid metric: weighted combination of normalized timeline and quality
            # Lower is better for both, so we want to minimize their sum
            # Normalize to 0-1 scale and combine (equal weight for both)
            timeline_score = 1 - portfolio.scores.timeline  # Invert so lower timeline = lower score
            quality_score = 1 - portfolio.scores.quality    # Invert so lower risk = lower score
            metric_value = (timeline_score + quality_score) / 2
        elif objective.primary_metric == 'cost_diversity_hybrid':
            # Hybrid metric: minimize cost while maximizing diversity
            # We want low cost (minimize) and high diversity (maximize)
            cost_score = 1 - portfolio.scores.cost         # Invert so lower cost = lower score
            diversity_score = portfolio.scores.diversity   # Keep as-is, we want this high
            # Combined: minimize cost_score and minimize (1 - diversity_score)
            metric_value = (cost_score + (1 - diversity_score)) / 2
        else:
            # Get from metrics
            metric_value = getattr(portfolio.metrics, objective.primary_metric)
        
        return metric_value
    
    async def optimize_all_strategies(
        self,
        baseline_strategies: Dict[str, Dict[str, float]]
    ) -> List[OptimizationResult]:
        """
        Optimize weights for all strategies that have defined objectives.
        
        Args:
            baseline_strategies: Dict mapping strategy name to baseline weights
            
        Returns:
            List of OptimizationResults for each strategy
        """
        results = []
        
        for strategy_name, objective in STRATEGY_OBJECTIVES.items():
            if strategy_name not in baseline_strategies:
                logger.warning(f"Skipping {strategy_name} - no baseline weights provided")
                continue
            
            baseline_weights = baseline_strategies[strategy_name]
            result = await self.optimize_strategy_weights(
                strategy_name, baseline_weights, objective
            )
            results.append(result)
        
        return results
    
    @staticmethod
    def save_results(results: List[OptimizationResult], output_file: str):
        """Save optimization results to JSON file"""
        output_path = Path(output_file)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        
        results_dict = {
            'optimization_date': datetime.now().isoformat(),
            'strategies': [
                {
                    'strategy_name': r.strategy_name,
                    'best_weights': r.best_weights,
                    'best_metric_value': r.best_metric_value,
                    'improvement_percentage': r.improvement_percentage,
                    'baseline_weights': r.baseline_weights,
                    'baseline_metric_value': r.baseline_metric_value,
                    'n_trials': r.n_trials,
                }
                for r in results
            ]
        }
        
        with open(output_path, 'w') as f:
            json.dump(results_dict, f, indent=2)
        
        logger.info(f"\nResults saved to: {output_path}")
        
    @staticmethod
    def print_summary(results: List[OptimizationResult]):
        """Print a summary of optimization results"""
        print("\n" + "="*100)
        print("WEIGHT OPTIMIZATION SUMMARY")
        print("="*100)
        
        for result in results:
            print(f"\n{result.strategy_name}:")
            print(f"  Baseline weights: {result.baseline_weights}")
            print(f"  Optimal weights:  {result.best_weights}")
            print(f"  Improvement:      {result.improvement_percentage:+.2f}%")
            print(f"  Baseline metric:  {result.baseline_metric_value:.4f}")
            print(f"  Optimal metric:   {result.best_metric_value:.4f}")
        
        print("\n" + "="*100)
