# Strategy Weight Optimization Experiments

This module provides tools to find empirically optimal weights for optimization strategies using **Bayesian Optimization**.

## Overview

Instead of using arbitrary weight values (like `timeline=3, cost=1`), this system:

1. **Tests different weight combinations** using Optuna's Bayesian Optimization
2. **Runs actual optimizations** with each weight configuration
3. **Measures real portfolio metrics** (timeline, cost, quality, diversity)
4. **Finds weights** that best achieve each strategy's objective

## Strategy Objectives

Each strategy is optimized for a specific goal:

| Strategy | Objective | Metric |
|----------|-----------|--------|
| **Speed-Optimized** | Minimize timeline | `projected_lpi` |
| **Cost-Optimized** | Minimize cost | `cost_per_patient` |
| **Quality-Focused** | Minimize risk | `risk_profile` |
| **Diversity-Maximized** | Maximize diversity | `diversity_index` |
| **Balanced** | Balance all objectives | `composite` score |
| **Hybrid-Speed-Quality** | Minimize both timeline & risk | Combined speed+quality score |
| **Hybrid-Cost-Diversity** | Minimize cost, maximize diversity | Combined cost+diversity score |

## Installation

Install Optuna dependency:

```bash
pip install optuna
# or
uv pip install optuna
```

## Usage

### Optimize All Strategies

Run optimization for all strategies (recommended for first run):

```bash
python -m backend.site_optimisation.experiments.run_weight_optimization
```

This will:
- Run 30 Bayesian optimization trials per strategy (default)
- Test weights in range [0.5, 5.0]
- Save results to `optimization_results.json`
- Print recommended weights for `strategies.py`

### Optimize Specific Strategy

Test a single strategy with more trials:

```bash
python -m backend.site_optimisation.experiments.run_weight_optimization \
    --strategy "Speed-Optimized" \
    --trials 50
```

### Custom Configuration

```bash
python -m backend.site_optimisation.experiments.run_weight_optimization \
    --trials 40 \
    --output results/custom_results.json \
    --strategy "Cost-Optimized"
```

## Example Output

```
================================================================================
WEIGHT OPTIMIZATION SUMMARY
================================================================================

Speed-Optimized:
  Baseline weights: {'timeline': 3.0, 'cost': 1.0, 'quality': 1.0, 'diversity': 1.0}
  Optimal weights:  {'timeline': 4.23, 'cost': 0.82, 'quality': 1.15, 'diversity': 1.03}
  Improvement:      +12.45%
  Baseline metric:  24.56
  Optimal metric:   21.50

Cost-Optimized:
  Baseline weights: {'timeline': 1.0, 'cost': 3.0, 'quality': 1.0, 'diversity': 1.0}
  Optimal weights:  {'timeline': 0.89, 'cost': 3.87, 'quality': 0.95, 'diversity': 1.12}
  Improvement:      +8.32%
  Baseline metric:  52340.23
  Optimal metric:   47985.67

================================================================================
```

## How It Works

### Bayesian Optimization (Optuna)

- **Intelligent Search**: Unlike grid search, Bayesian optimization learns from previous trials
- **Sample Efficient**: Finds good solutions with fewer evaluations
- **TPE Sampler**: Uses Tree-structured Parzen Estimator for efficient exploration

### Weight Search Space

Each weight dimension (timeline, cost, quality, diversity) is sampled from:
- **Range**: [0.5, 5.0]
- **Distribution**: Continuous uniform
- **Independent**: Each dimension explored independently

### Evaluation Process

For each weight combination:
1. Create temporary strategy with test weights
2. Run NSGA-II optimization on actual site data
3. Measure primary metric from resulting portfolio
4. Return metric value to Optuna
5. Optuna suggests next weights to try

## Applying Results

After optimization completes, you'll get recommended weights:

```python
# Copy these to backend/site_optimisation/core/strategies.py

Strategy(
    name="Speed-Optimized",
    weights=OptimizationWeights(
        timeline=4.23,
        cost=0.82,
        quality=1.15,
        diversity=1.03
    ),
    color="#3b82f6",
)
```

## Advanced Usage

### Programmatic Usage

```python
from backend.site_optimisation.experiments.weight_optimizer import WeightOptimizer
from backend.site_optimisation.models.optimization import OptimizationConstraints

# Setup
sites = get_sites()
constraints = OptimizationConstraints(...)
optimizer = WeightOptimizer(sites, constraints, n_trials=50)

# Optimize single strategy
baseline = {'timeline': 3.0, 'cost': 1.0, 'quality': 1.0, 'diversity': 1.0}
objective = STRATEGY_OBJECTIVES["Speed-Optimized"]
result = await optimizer.optimize_strategy_weights(
    "Speed-Optimized", baseline, objective
)

# Check results
print(f"Best weights: {result.best_weights}")
print(f"Improvement: {result.improvement_percentage:.2f}%")
```

## Notes

- **Runtime**: Each strategy takes ~5-10 minutes with 30 trials (depends on site count)
- **Reproducibility**: Uses fixed seed (42) for Optuna sampler
- **Constraints**: Uses standard constraints - adjust in script for your use case
- **No Overfitting**: Optimization runs on same data used in production

## Interpretation

**High weight** = That objective is important for this strategy
**Low weight** = That objective is less important

Example:
- Speed-Optimized with `timeline=4.23` means timeline heavily influences selection
- Speed-Optimized with `cost=0.82` means cost is less important (can be higher)

## Future Enhancements

- [ ] Cross-validation with different constraint sets
- [ ] Multi-objective optimization (Pareto front analysis)
- [ ] Sensitivity analysis and confidence intervals
- [ ] Historical data validation
- [ ] A/B testing framework for production
