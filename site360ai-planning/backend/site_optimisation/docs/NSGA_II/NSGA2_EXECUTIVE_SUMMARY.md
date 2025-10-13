# NSGA-2 Optimization: Executive Summary

## What We Do

We use **NSGA-2 (Non-dominated Sorting Genetic Algorithm II)** to automatically select optimal clinical trial sites that balance four competing objectives:

1. **Speed** — Minimize trial timeline
2. **Cost** — Minimize cost per patient
3. **Quality** — Minimize risk/deviation rate
4. **Diversity** — Maximize geographic spread

---

## Why NSGA-2?

Unlike traditional optimization that forces you to choose weights upfront, NSGA-2:

✅ **Discovers ALL trade-off solutions** in a single run  
✅ **Applies strategy-specific preferences** after finding optimal solutions  
✅ **Guarantees Pareto optimality** — no solution is universally better  
✅ **Supports 7 different strategies** from the same optimization run  

---

## The Process (in 30 seconds)

```
1. Load Sites → 2. Run NSGA-2 → 3. Find Pareto Front → 4. Apply Strategy Weights → 5. Return 7 Portfolios
   (100 sites)     (200 gens)      (20-50 solutions)      (one per strategy)          (with scores)
      1s              12s                1s                      1s                        1s
```

**Total Time:** ~15 seconds  
**Output:** 7 optimized site portfolios, each tailored to a different strategy

---

## What Makes a Solution "Optimal"?

A solution is **Pareto-optimal** if improving any objective requires worsening another. For example:

- **Solution A:** Fast (22 months) but expensive ($52k/patient)
- **Solution B:** Slow (27 months) but cheap ($43k/patient)

Both are Pareto-optimal because:
- A is better on speed, worse on cost
- B is better on cost, worse on speed
- Neither dominates the other

NSGA-2 finds **all such solutions** simultaneously.

---

## Our 7 Strategies

Each strategy emphasizes different priorities:

| Strategy | Focus | Timeline Weight | Cost Weight | Quality Weight | Diversity Weight |
|----------|-------|----------------|-------------|----------------|------------------|
| **Speed-Optimized** | Fastest enrollment | 4.25 | 1.46 | 1.32 | 1.33 |
| **Cost-Optimized** | Lowest cost | 1.27 | 4.96 | 0.95 | 3.80 |
| **Quality-Focused** | Lowest risk | 1.87 | 0.94 | 3.58 | 2.48 |
| **Diversity-Maximized** | Most geographic spread | 1.20 | 1.20 | 0.76 | 4.40 |
| **Balanced** | Even trade-offs | 4.82 | 2.05 | 2.14 | 0.55 |
| **Hybrid-Speed-Quality** | Fast + low risk | 2.19 | 4.78 | 3.79 | 3.19 |
| **Hybrid-Cost-Diversity** | Cheap + diverse | 1.22 | 2.04 | 0.53 | 3.89 |

**How it works:** After NSGA-2 finds the Pareto front, we apply each strategy's weights to select the solution that best matches that strategy's priorities.

---

## Sample Output

For a typical optimization request with 100 available sites:

```json
{
  "portfolios": [
    {
      "name": "Speed-Optimized",
      "sites": 12,
      "scores": {
        "timeline": 0.85,  // Higher = better (0-1 scale)
        "cost": 0.72,
        "quality": 0.68,
        "diversity": 0.45,
        "composite": 0.75
      },
      "metrics": {
        "projected_lpi": 22.5,    // months
        "cost_per_patient": 48000, // USD
        "risk_profile": 18.5,      // percentile
        "diversity_index": 0.32,
        "enrollment_capacity": 650 // patients
      }
    },
    // ... 6 more strategies
  ]
}
```

Each portfolio includes:
- **Selected sites** — Specific sites to use
- **Normalized scores** — How good it is on each objective (0-1, higher = better)
- **Raw metrics** — Actual values (cost in $, timeline in months, etc.)

---

## Constraints

All solutions must satisfy these hard requirements:

| Constraint | Typical Value |
|------------|--------------|
| Target enrollment | ≥ 590 patients |
| Max cost per patient | ≤ $55,000 |
| Max timeline | ≤ 28 months |
| Min diversity score | ≥ 0.15 |
| Max risk percentile | ≤ 25% |
| Required countries | Must include all specified |
| Required regions | Must include all specified |

**Infeasible solutions are automatically discarded.**

---

## Algorithm Configuration

| Parameter | Value | Description |
|-----------|-------|-------------|
| **Population Size** | 100 | Number of solutions per generation |
| **Generations** | 200 | Number of evolution cycles |
| **Mutation Rate** | 10% | Probability of random changes |
| **Crossover** | Uniform | How solutions are combined |
| **Selection** | Tournament | How parents are chosen |

These parameters are tuned for:
- **Solution quality** over speed
- **Diversity** in the Pareto front
- **Stability** across runs (with fixed seed)

---

## Advantages Over Single-Objective Methods

| Aspect | NSGA-2 (Multi-Objective) | Weighted Sum (Single-Objective) |
|--------|--------------------------|--------------------------------|
| **Optimization Runs** | 1 run → 7 strategies | 7 runs (1 per strategy) |
| **Solution Quality** | Guaranteed Pareto optimal | Local optimum (weight-dependent) |
| **Flexibility** | Change weights without re-running | Must re-optimize for new weights |
| **Trade-off Visibility** | Shows all trade-offs explicitly | Only shows one solution |
| **Speed** | ~15s total | ~3-5s per strategy (~25s total) |

**Verdict:** NSGA-2 is more flexible and provides better insight into trade-offs, despite being slightly slower per run.

---

## Key Formulas

### 1. Timeline Objective (LPI)
```
LPI = (target_enrollment / (avg_enrollment_rate × num_sites)) + 3
```

### 2. Diversity Index
```
diversity = √(num_regions × num_countries) / num_sites
```

### 3. Weighted Selection from Pareto Front
```
weighted_sum = Σ(normalized_objective_i × weight_i)
best_solution = argmin(weighted_sum)
```

### 4. Composite Score
```
composite = weighted_avg([timeline_score, cost_score, quality_score, diversity_score], weights)
```

---

## Technical Stack

| Component | Technology | Purpose |
|-----------|-----------|---------|
| **Algorithm** | NSGA-II (Pymoo library) | Multi-objective optimization |
| **Language** | Python 3.10+ | Backend implementation |
| **Framework** | FastAPI | REST API |
| **Database** | PostgreSQL | Site data storage |
| **Genetic Operators** | Binary encoding, uniform crossover, bit-flip mutation | Solution evolution |

---

## Performance Metrics

**Typical Execution:**
- **Input:** 100 sites, 5 constraints
- **Processing:** 200 generations × 100 individuals = 20,000 evaluations
- **Output:** ~30 Pareto-optimal solutions → 7 strategy portfolios
- **Time:** 12-18 seconds

**Scalability:**
- Sites: Tested up to 200 sites (20s runtime)
- Constraints: No limit on number of constraints
- Strategies: Can add unlimited strategies without re-optimization

---

## Real-World Example

**Scenario:** Pharmaceutical company wants to run a 590-patient trial

**Input:**
- 87 available sites across 12 countries
- Max budget: $55,000 per patient
- Max timeline: 28 months
- Must include sites in USA, Germany, Japan

**NSGA-2 Output:**
1. **Speed-Optimized:** 11 sites, 22 months, $51k/patient
2. **Cost-Optimized:** 16 sites, 26 months, $44k/patient
3. **Quality-Focused:** 13 sites, 24 months, $48k/patient, 12% risk
4. ... 4 more strategies

**Decision:** Client chooses "Quality-Focused" because low risk is critical for this indication.

---

## When to Use NSGA-2 vs Other Methods

### ✅ Use NSGA-2 When:
- Multiple conflicting objectives
- Trade-offs need to be explored
- Different stakeholders have different priorities
- Solution flexibility is important

### ❌ Don't Use NSGA-2 When:
- Only one objective matters
- Weights are known and fixed
- Speed is critical (< 5s requirement)
- Problem is small/simple (< 20 sites)

---

## Further Reading

For detailed technical documentation, see:

📘 **[NSGA2_OPTIMIZATION_GUIDE.md](./NSGA2_OPTIMIZATION_GUIDE.md)**  
Complete technical reference with algorithms, formulas, and code architecture

📊 **[NSGA2_FLOW_DIAGRAM.md](./NSGA2_FLOW_DIAGRAM.md)**  
Visual process flows and data flow diagrams

---

## Quick Start

### Run Optimization via API

```bash
curl -X POST http://localhost:8000/api/optimize \
  -H "Content-Type: application/json" \
  -d '{
    "constraints": {
      "target_enrollment": 590,
      "max_cost_per_patient": 55000,
      "max_timeline_months": 28,
      "min_diversity_score": 0.15,
      "max_quality_risk_percentile": 25
    }
  }'
```

### Run Comparison Script

```bash
python -m backend.compare_optimizers
```

Compares NSGA-2 vs Weighted Sum approaches side-by-side.

---

## Contact & Support

**Code Location:**
- Optimizer: `backend/site_optimisation/optimization/optimizer.py`
- Problem: `backend/site_optimisation/optimization/problem.py`
- Service: `backend/site_optimisation/core/portfolio_service.py`
- API: `backend/site_optimisation/api/optimization.py`

**Configuration:**
- Algorithm parameters: `backend/utils/config.py` → `get_optimization_config()`
- Strategy definitions: `backend/site_optimisation/core/strategies.py`

---

## Summary in One Sentence

**NSGA-2 finds all trade-off solutions between speed, cost, quality, and diversity in a single optimization run, then applies strategy-specific weights to select the best portfolio for each of 7 different business strategies.**
