# NSGA-2 Optimization for Site Selection Strategy

## Overview

This document explains how the **NSGA-2 (Non-dominated Sorting Genetic Algorithm II)** multi-objective optimization algorithm generates site selection portfolios for different strategies.

### What is NSGA-2?

NSGA-2 is a multi-objective genetic algorithm that finds **Pareto-optimal solutions** — a set of trade-off solutions where improving one objective requires sacrificing another. Unlike single-objective algorithms, NSGA-2 discovers multiple non-dominated solutions simultaneously.

**Key Characteristics:**
- **Multi-objective:** Optimizes 4 independent objectives without combining them
- **Non-dominated sorting:** Ranks solutions based on Pareto dominance
- **Crowding distance:** Maintains diversity in the solution set
- **Elitist:** Best solutions are preserved across generations

---

## Optimization Objectives

The algorithm optimizes 4 independent objectives (**all minimized**):

### 1. Timeline (Speed)
**Objective:** Minimize projected Last Patient In (LPI) timeline
- **Formula:** `(target_enrollment / (avg_enrollment_rate × num_sites)) + 3`
- **Normalization Range:** 12-48 months

### 2. Cost
**Objective:** Minimize average cost per patient
- **Metric:** Average of all selected sites' cost per patient
- **Normalization Range:** Dynamic (min/max from available sites)

### 3. Quality (Risk)
**Objective:** Minimize portfolio risk profile
- **Metric:** Average deviation rate across selected sites
- **Normalization Range:** Dynamic (converted to percentile 0-100%)

### 4. Diversity
**Objective:** Maximize geographic diversity (converted to minimization)
- **Formula:** `√(regions × countries) / num_sites`
- **Normalization Range:** 0-1
- **Note:** Inverted for minimization: `1 - normalized_diversity`

---

## Constraints

The algorithm enforces 7 hard constraints (solutions violating constraints are penalized):

| Constraint | Type | Enforcement |
|------------|------|-------------|
| **Max Cost per Patient** | Upper bound | ≤ `max_cost_per_patient` |
| **Max Timeline** | Upper bound | ≤ `max_timeline_months` |
| **Min Diversity Score** | Lower bound | ≥ `min_diversity_score` |
| **Max Quality Risk** | Upper bound | ≤ `max_quality_risk_percentile` |
| **Target Enrollment** | Lower bound | ≥ `target_enrollment` |
| **Required Countries** | Set inclusion | All required countries present |
| **Required Regions** | Set inclusion | All required regions present |

---

## Algorithm Configuration

From `backend/utils/config.py` via `APISettings.get_optimization_config()`:

```python
{
    "seed": 42,                    # Reproducibility
    "pop_size": 100,               # Population size per generation
    "n_gen": 200,                  # Number of generations
    "mutation_prob": 0.1           # Bit-flip mutation probability
}
```

### Genetic Operators

| Operator | Implementation | Purpose |
|----------|---------------|---------|
| **Sampling** | `BinaryRandomSampling()` | Initial population generation |
| **Crossover** | `UniformCrossover()` | Combine parent solutions |
| **Mutation** | `BitflipMutation(prob=0.1)` | Random bit flips for exploration |
| **Selection** | Pareto ranking + crowding distance | Maintain diverse Pareto front |

---

## Complete Optimization Flow

### Step 1: Initialize Optimizer

```python
optimizer = PortfolioOptimizer(sites, constraints)
```

**Inputs:**
- `sites`: List[Site] — All available clinical sites
- `constraints`: OptimizationConstraints — Boundary conditions

### Step 2: Run NSGA-2 to Generate Pareto Front

```python
pareto_front = await optimizer.optimize_for_strategy(
    neutral_strategy,
    return_pareto_front=True
)
```

**Process:**
1. **Problem Definition** (`PortfolioOptimizationProblem`)
   - Binary decision variables (site selected/not selected)
   - 4 objectives (timeline, cost, quality, diversity)
   - 7 constraint functions

2. **Algorithm Execution**
   - Initialize random population (pop_size=100)
   - Evaluate each individual's objectives and constraints
   - Iterate for n_gen=200 generations:
     - **Selection:** Tournament selection based on rank + crowding
     - **Crossover:** Uniform crossover to create offspring
     - **Mutation:** Bit-flip mutation (10% probability)
     - **Combine:** Merge parents and offspring
     - **Sort:** Non-dominated sorting + crowding distance
     - **Truncate:** Select best pop_size individuals

3. **Output:** 
   - Pareto front with N non-dominated solutions (typically 20-50)
   - Each solution is a unique trade-off between objectives

### Step 3: Apply Strategy Weights to Select Best Solution

For each predefined strategy (e.g., Speed-Optimized, Cost-Optimized):

```python
best_candidate = _select_best_from_pareto_front(pareto_front, strategy)
```

**Process:**
1. Extract normalized scores from all Pareto solutions
2. Apply strategy-specific weights:
   ```python
   weighted_sum = Σ(objective_i × weight_i)
   ```
3. Select solution with **minimum weighted sum**
4. Assign strategy name and color to selected portfolio

**Example Strategy Weights:**

| Strategy | Timeline | Cost | Quality | Diversity |
|----------|----------|------|---------|-----------|
| Speed-Optimized | 4.25 | 1.46 | 1.32 | 1.33 |
| Cost-Optimized | 1.27 | 4.96 | 0.95 | 3.80 |
| Quality-Focused | 1.87 | 0.94 | 3.58 | 2.48 |
| Balanced | 4.82 | 2.05 | 2.14 | 0.55 |

### Step 4: Validate Constraints

```python
if satisfies_constraints(best_candidate, strategy_constraints):
    strategy_portfolios.append(best_candidate)
```

Final validation ensures selected portfolio meets all hard constraints.

---

## Output: Portfolio Candidate

Each strategy produces a `PortfolioCandidate`:

```python
{
    "id": "uuid",
    "name": "Speed-Optimized",
    "color": "#3b82f6",
    "sites": [Site1, Site2, ...],  # Selected sites
    "scores": {
        "timeline": 0.85,      # Higher = faster (0-1)
        "cost": 0.72,          # Higher = cheaper (0-1)
        "quality": 0.68,       # Higher = better quality (0-1)
        "diversity": 0.45,     # Higher = more diverse (0-1)
        "composite": 0.75      # Weighted average
    },
    "metrics": {
        "projected_lpi": 24.5,           # months
        "cost_per_patient": 48000,        # USD
        "risk_profile": 18.5,             # percentile
        "diversity_index": 0.32,          # index
        "enrollment_capacity": 650        # patients
    }
}
```

### Score Calculation

Scores are normalized to 0-1 range (higher is better):

```python
timeline_score = 1 - normalize(projected_lpi, 12, 48)
cost_score = 1 - normalize(cost_per_patient, cost_min, cost_max)
quality_score = 1 - normalize(risk_profile, risk_min, risk_max)
diversity_score = normalize(diversity_index, 0, 1)

composite_score = weighted_average([timeline, cost, quality, diversity], strategy_weights)
```

---

## Key Advantages of NSGA-2 Approach

### 1. **True Multi-Objective Optimization**
- Discovers all trade-off solutions in a single run
- No bias from premature weight selection

### 2. **Flexibility**
- Same Pareto front can serve multiple strategies
- Easy to add new strategies without re-running optimization

### 3. **Solution Quality**
- Guaranteed Pareto optimality
- Maintains diversity in solution space

### 4. **Constraint Handling**
- Hard constraints enforced through penalty functions
- Infeasible solutions automatically discarded

---

## Execution Timeline

**Typical Performance:**
- Population: 100 individuals
- Generations: 200
- Sites: ~50-100
- **Execution Time:** 5-15 seconds per optimization
- **Pareto Front Size:** 20-50 non-dominated solutions

---

## Algorithm Parameters Reference

### Pymoo NSGA2 Configuration

```python
NSGA2(
    pop_size=100,                          # Population size
    sampling=BinaryRandomSampling(),       # Random binary initialization
    crossover=UniformCrossover(),          # Uniform crossover operator
    mutation=BitflipMutation(prob=0.1),    # 10% bit-flip probability
    eliminate_duplicates=True              # Remove duplicate solutions
)
```

### Termination Criterion

```python
get_termination("n_gen", 200)  # Stop after 200 generations
```

---

## API Integration

### Endpoint: `/api/optimize`

**Request:**
```json
{
  "constraints": {
    "target_enrollment": 590,
    "max_cost_per_patient": 55000,
    "max_timeline_months": 28,
    "min_diversity_score": 0.15,
    "max_quality_risk_percentile": 25
  }
}
```

**Response:**
```json
{
  "portfolios": [
    {
      "id": "uuid",
      "name": "Speed-Optimized",
      "sites": [...],
      "scores": {...},
      "metrics": {...}
    },
    // ... other strategies
  ]
}
```

**Flow:**
1. API receives constraints
2. Loads sites from database
3. Calls `run_optimizations(sites, constraints)`
4. Returns list of portfolio candidates (one per strategy)

---

## Code Architecture

### Key Files

| File | Purpose |
|------|---------|
| `optimization/optimizer.py` | NSGA-2 optimizer implementation |
| `optimization/problem.py` | Problem definition (objectives + constraints) |
| `core/portfolio_service.py` | High-level orchestration logic |
| `core/strategies.py` | Strategy definitions with weights |
| `models/optimization.py` | Data models (Constraints, Weights, Scores) |
| `api/optimization.py` | API endpoint |

### Class Hierarchy

```
PortfolioOptimizer
  └─> PortfolioOptimizationProblem (extends pymoo.Problem)
        └─> NSGA2 (from pymoo)
              └─> minimize() → Result with Pareto front
```

---

## Comparison: NSGA-2 vs Weighted Sum

| Aspect | NSGA-2 | Weighted Sum |
|--------|--------|--------------|
| **Approach** | Multi-objective | Single-objective |
| **Output** | Pareto front | Single solution |
| **Speed** | Slower (~2x) | Faster |
| **Flexibility** | One run → multiple strategies | One run per strategy |
| **Solution Quality** | Guaranteed Pareto optimal | Local optimum (weight-dependent) |
| **Use Case** | When exploring trade-offs | When weights are known upfront |

**Current Implementation:** Uses NSGA-2 for better solution quality and flexibility.

---

## Debugging & Validation

### Logging

Set logging level to DEBUG to see:
- Problem initialization
- Normalization bounds
- Objective values per generation
- Final fitness and rankings

```python
logger.debug(f"Objectives: timeline={t}, cost={c}, quality={q}, diversity={d}")
```

### Validation Script

Run `backend/compare_optimizers.py` to compare NSGA-2 vs Weighted Sum approaches:

```bash
python -m backend.compare_optimizers
```

**Output:**
- Side-by-side comparison of both methods
- Execution time analysis
- Solution quality metrics
- Recommendations

---

## Summary

**NSGA-2 Optimization in 5 Steps:**

1. **Setup:** Load sites + define constraints
2. **Optimize:** Run NSGA-2 to generate Pareto front (20-50 solutions)
3. **Select:** Apply each strategy's weights to pick best solution from Pareto front
4. **Validate:** Ensure constraints are satisfied
5. **Return:** Portfolio candidates with scores and metrics for each strategy

**Result:** 7 optimized portfolios (one per strategy), each representing different trade-offs between speed, cost, quality, and diversity.
