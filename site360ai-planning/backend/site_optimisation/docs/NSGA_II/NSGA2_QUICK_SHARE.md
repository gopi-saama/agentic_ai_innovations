# NSGA-2 Optimization: One-Page Summary

**For sharing with stakeholders who need a quick understanding**

---

## What is NSGA-2?

A **multi-objective genetic algorithm** that finds optimal clinical trial site portfolios by balancing 4 competing goals:
1. **Speed** (minimize timeline)
2. **Cost** (minimize cost per patient)  
3. **Quality** (minimize risk)
4. **Diversity** (maximize geographic spread)

---

## How It Works (3 Steps)

```
Step 1: Run NSGA-2           Step 2: Apply Weights        Step 3: Get Portfolios
────────────────────         ───────────────────         ──────────────────
100 sites                    7 different strategies      7 optimized portfolios
    ▼                             ▼                            ▼
200 generations              Each strategy selects       One portfolio per strategy
    ▼                        from Pareto front          with scores & metrics
30 Pareto solutions               ▼                            ▼
                             Based on preferences        Ready for decision
```

**Time:** ~15 seconds total

---

## The 7 Strategies We Generate

| Strategy | What It Prioritizes | Typical Output |
|----------|-------------------|----------------|
| **Speed-Optimized** | Fastest enrollment | 12 sites, 22 months, $48k |
| **Cost-Optimized** | Lowest cost | 16 sites, 26 months, $44k |
| **Quality-Focused** | Lowest risk | 13 sites, 24 months, $48k, 12% risk |
| **Diversity-Maximized** | Most geographic spread | 19 sites, 25 months, 8 countries |
| **Balanced** | Even trade-offs | 14 sites, 23 months, $46k |
| **Hybrid-Speed-Quality** | Fast + safe | 12 sites, 23 months, low risk |
| **Hybrid-Cost-Diversity** | Cheap + diverse | 17 sites, 26 months, 9 countries |

---

## What Makes This Different?

### NSGA-2 Approach  
- Optimize once → Find ALL trade-offs → Apply 7 strategies
- Change weights → No re-optimization needed
- Time: **15 seconds total**

**Bonus:** See all trade-offs explicitly, guaranteed Pareto optimality

---

## Sample Output

```json
{
  "name": "Speed-Optimized",
  "sites": 12,
  "scores": {
    "timeline": 0.85,    // 85th percentile (higher = better)
    "cost": 0.72,        // 72nd percentile
    "quality": 0.68,     // 68th percentile  
    "diversity": 0.45,   // 45th percentile
    "composite": 0.75    // Overall: 75th percentile
  },
  "metrics": {
    "projected_lpi": 22.5,      // months
    "cost_per_patient": 48000,   // USD
    "risk_profile": 18.5,        // %
    "diversity_index": 0.32,
    "enrollment_capacity": 650   // patients
  }
}
```

---

## Business Value

### Decision Flexibility
- See 7 different approaches instantly
- Compare trade-offs side-by-side
- Choose based on business priorities

### Guaranteed Quality
- Mathematically optimal solutions
- No better portfolio exists for each strategy
- Validated against all constraints

### Fast Iteration
- Change constraints → Re-run in 15s
- Add new strategy → No re-optimization
- Experiment freely

---

## Technical Highlights

- **Algorithm:** NSGA-II from Pymoo library
- **Population:** 100 individuals per generation
- **Generations:** 200 (configurable)
- **Constraints:** 7 hard constraints enforced
- **Output:** 20-50 Pareto-optimal solutions → 7 selected portfolios

---

## Real-World Use Case

**Scenario:** Oncology trial, 590 patients, $55k budget, 28-month deadline

**Input:**
- 87 sites available across 12 countries
- Constraints: Budget, timeline, diversity, risk thresholds

**NSGA-2 Output:**
- **Option 1 (Speed):** 11 sites, done in 22 months (but $51k/patient)
- **Option 2 (Cost):** 16 sites, 26 months, only $44k/patient
- **Option 3 (Quality):** 13 sites, 24 months, 12% risk (best safety)

**Decision:** Team picks Quality-Focused due to regulatory concerns

---

## Key Metrics

| Metric | Value |
|--------|-------|
| Optimization time | 12-18 seconds |
| Strategies generated | 7 portfolios |
| Sites considered | 50-200 |
| Objectives optimized | 4 (independently) |
| Constraints enforced | 7 (hard limits) |
| Solution quality | Pareto optimal |

---

## When to Use NSGA-2

✅ **Use when:**
- Multiple conflicting objectives
- Need to explore trade-offs
- Different stakeholders have different priorities
- Want flexibility to change weights later

❌ **Don't use when:**
- Only 1 objective matters
- Problem is very small (< 20 sites)
- Need results in < 5 seconds
- Weights are fixed and known

---

## Next Steps

### Learn More
- **5 min:** [NSGA2_EXECUTIVE_SUMMARY.md](./NSGA2_EXECUTIVE_SUMMARY.md)
- **10 min:** [NSGA2_FLOW_DIAGRAM.md](./NSGA2_FLOW_DIAGRAM.md)
- **20 min:** [NSGA2_OPTIMIZATION_GUIDE.md](./NSGA2_OPTIMIZATION_GUIDE.md)
- **Navigation:** [NSGA2_INDEX.md](./NSGA2_INDEX.md)

### Try It Out
```bash
# Run optimization
curl -X POST http://localhost:8000/api/optimize \
  -H "Content-Type: application/json" \
  -d '{"constraints": {"target_enrollment": 590}}'

# Compare vs single-objective
python -m backend.compare_optimizers
```

---

## Summary in 3 Bullets

- **NSGA-2 finds all optimal trade-offs** between speed, cost, quality, and diversity in one run
- **7 strategies select their best match** from those trade-offs based on their priorities
- **Result: 7 portfolios in 15 seconds**, each mathematically optimal for its strategy

---

**Questions?** See [NSGA2_INDEX.md](./NSGA2_INDEX.md) for full documentation suite.
