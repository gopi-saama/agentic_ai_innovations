# NSGA-2 Optimization for Clinical Trial Site Selection

## 1. Why NSGA-2?

**NSGA-2** finds optimal clinical trial site portfolios by simultaneously balancing 4 competing objectives:

1. **Speed** (minimize timeline)
2. **Cost** (minimize cost per patient)  
3. **Quality** (minimize risk)
4. **Diversity** (maximize geographic spread)

**Key Advantage:** Instead of finding one "best" solution, NSGA-2 finds **multiple optimal trade-off solutions** in a single run (~15 seconds), allowing decision-makers to choose based on their priorities.

---

## 2. The Problem We're Solving

### Real-World Scenario
A pharmaceutical company needs to select sites for a clinical trial with:
- **Target:** 590 patients enrolled
- **Budget:** $55,000 per patient maximum
- **Timeline:** 28 months maximum
- **Geographic requirements:** Must include USA, Germany, and Japan
- **Available sites:** 87 sites across 12 countries

### The Challenge
These objectives conflict with each other:
- **Faster enrollment** often means more expensive sites
- **Lower cost** might increase timeline or risk
- **Higher diversity** may compromise speed or quality
- **Lower risk** typically means higher costs

**NSGA-2 approach:** Find all optimal trade-offs in one run, then select based on strategy

---

## 3. Core Concepts

### 3.1 The Four Objectives

| Objective | Goal | How It's Measured |
|-----------|------|-------------------|
| **Timeline** | Minimize | LPI = (target_enrollment / (avg_enrollment_rate × num_sites)) + 3 months |
| **Cost** | Minimize | Average cost per patient across selected sites |
| **Quality/Risk** | Minimize | Risk percentile (0-100%) based on historical site performance |
| **Diversity** | Maximize | √(num_regions × num_countries) / num_sites |

### 3.2 Pareto Optimality

A solution is **Pareto-optimal** if you cannot improve any objective without making another objective worse.

**Example:**
- **Solution A:** Fast (22 months) but expensive ($52k/patient)
- **Solution B:** Slow (27 months) but cheap ($43k/patient)

Both are Pareto-optimal because:
- A is better on speed, worse on cost
- B is better on cost, worse on speed
- Neither dominates the other

**NSGA-2 finds 20-50 such solutions simultaneously** — this is called the **Pareto front**.

### 3.3 Constraints

All solutions must satisfy these **hard requirements** (automatically enforced):

| Constraint | Typical Value | Description |
|------------|---------------|-------------|
| **Target enrollment** | ≥ 590 patients | Minimum patients needed for trial |
| **Max cost per patient** | ≤ $55,000 | Budget constraint |
| **Max timeline** | ≤ 28 months | Trial duration limit |
| **Min diversity score** | ≥ 0.15 | Minimum geographic spread |
| **Max risk percentile** | ≤ 25% | Maximum acceptable risk |
| **Required countries** | Must include all specified | Regulatory requirements |
| **Required regions** | Must include all specified | Geographic coverage |

**Infeasible solutions are automatically discarded during optimization.**

---

## 4. How It Works (Overview)

```
Step 1: Run NSGA-2           Step 2: Apply Weights        Step 3: Return Portfolios
────────────────────         ───────────────────         ───────────────────────
100 sites                    7 different strategies      7 optimized portfolios
    ▼                             ▼                            ▼
200 generations              Each strategy selects       One per strategy with
    ▼                        from Pareto front           scores & site details
20-50 Pareto solutions            ▼                            ▼
                             Based on preferences        Ready for decision
```

**Total Time:** ~15 seconds  
**Output:** 7 optimized site portfolios, each tailored to a different business strategy

---

## 5. The Complete Process Flow

```
┌─────────────────────────────────────────────────────────────────┐
│                         INPUT PHASE                             │
└─────────────────────────────────────────────────────────────────┘
                                ▼
        ┌──────────────────────────────────────┐
        │  Load Sites from Database            │
        │  • 50-100 clinical sites             │
        │  • Site metadata (cost, timeline,    │
        │    enrollment, risk, location)       │
        └──────────────────────────────────────┘
                                ▼
        ┌──────────────────────────────────────┐
        │  Define Optimization Constraints     │
        │  • Target enrollment: 590            │
        │  • Max cost: $55,000/patient         │
        │  • Max timeline: 28 months           │
        │  • Min diversity: 0.15               │
        │  • Max risk: 25%                     │
        └──────────────────────────────────────┘
                                ▼
┌─────────────────────────────────────────────────────────────────┐
│                    OPTIMIZATION PHASE                           │
└─────────────────────────────────────────────────────────────────┘
                                ▼
        ┌──────────────────────────────────────┐
        │  Initialize NSGA-2 Algorithm         │
        │  • Population: 100 individuals       │
        │  • Generations: 200                  │
        │  • Mutation prob: 10%                │
        └──────────────────────────────────────┘
                                ▼
        ┌──────────────────────────────────────┐
        │  Generation Loop (1-200)             │
        └──────────────────────────────────────┘
                                ▼
        ┌─────────────────────────────────────────────┐
        │  FOR EACH GENERATION:                       │
        │                                             │
        │  1. Evaluate Population                     │
        │     ├─ Calculate 4 objectives               │
        │     │  • Timeline (minimize)                │
        │     │  • Cost (minimize)                    │
        │     │  • Quality/Risk (minimize)            │
        │     │  • Diversity (maximize → minimize)    │
        │     └─ Check 7 constraints                  │
        │        • Cost, timeline, diversity, risk    │
        │        • Enrollment, countries, regions     │
        │                                             │
        │  2. Non-Dominated Sorting                   │
        │     └─ Rank solutions by Pareto dominance   │
        │                                             │
        │  3. Calculate Crowding Distance             │
        │     └─ Measure solution diversity           │
        │                                             │
        │  4. Selection                               │
        │     └─ Tournament selection (rank+crowd)    │
        │                                             │
        │  5. Crossover                               │
        │     └─ Uniform crossover creates offspring  │
        │                                             │
        │  6. Mutation                                │
        │     └─ Bit-flip mutation (10% prob)         │
        │                                             │
        │  7. Combine & Truncate                      │
        │     └─ Keep best 100 for next generation    │
        └─────────────────────────────────────────────┘
                                ▼
        ┌──────────────────────────────────────┐
        │  Extract Pareto Front                │
        │  • 20-50 non-dominated solutions     │
        │  • Each solution: unique trade-off   │
        └──────────────────────────────────────┘
                                ▼
┌─────────────────────────────────────────────────────────────────┐
│                    STRATEGY SELECTION PHASE                     │
└─────────────────────────────────────────────────────────────────┘
                                ▼
        ┌──────────────────────────────────────┐
        │  Apply Strategy Weights              │
        │  (Repeat for each strategy)          │
        └──────────────────────────────────────┘
                                ▼
    ┌───────────────────────────────────────────────────┐
    │  Strategy 1: Speed-Optimized                      │
    │  Weights: [Timeline:4.25, Cost:1.46,              │
    │            Quality:1.32, Diversity:1.33]          │
    │  ▼                                                │
    │  Calculate weighted sum for each Pareto solution  │
    │  Select solution with MINIMUM weighted sum        │
    │  ▼                                                │
    │  Portfolio: 12 sites, Timeline=22mo, Cost=$48k    │
    └───────────────────────────────────────────────────┘
                                ▼
    ┌───────────────────────────────────────────────────┐
    │  Strategy 2: Cost-Optimized                       │
    │  Weights: [Timeline:1.27, Cost:4.96,              │
    │            Quality:0.95, Diversity:3.80]          │
    │  ▼                                                │
    │  Portfolio: 18 sites, Timeline=26mo, Cost=$42k    │
    └───────────────────────────────────────────────────┘
                                ▼
    ┌───────────────────────────────────────────────────┐
    │  ... (5 more strategies)                          │
    │  • Quality-Focused                                │
    │  • Diversity-Maximized                            │
    │  • Balanced                                       │
    │  • Hybrid-Speed-Quality                           │
    │  • Hybrid-Cost-Diversity                          │
    └───────────────────────────────────────────────────┘
                                ▼
        ┌──────────────────────────────────────┐
        │  Validate Constraints                │
        │  Keep only feasible portfolios       │
        └──────────────────────────────────────┘
                                ▼
┌─────────────────────────────────────────────────────────────────┐
│                         OUTPUT PHASE                            │
└─────────────────────────────────────────────────────────────────┘
                                ▼
        ┌──────────────────────────────────────┐
        │  Return Portfolio Candidates         │
        │  • 7 optimized portfolios            │
        │  • Each with scores & metrics        │
        │  • Each with selected sites          │
        └──────────────────────────────────────┘
```

---

## 6. The 7 Business Strategies

After NSGA-2 generates the Pareto front (20-50 optimal solutions), we apply **7 different strategy weights** to select the best portfolio for each business priority:

| Strategy | What It Prioritizes | Weight Distribution | Typical Output |
|----------|---------------------|---------------------|----------------|
| **Speed-Optimized** | Fastest enrollment | Timeline: 4.25, Cost: 1.46, Quality: 1.32, Diversity: 1.33 | 12 sites, 22 months, $48k |
| **Cost-Optimized** | Lowest cost | Timeline: 1.27, Cost: 4.96, Quality: 0.95, Diversity: 3.80 | 16 sites, 26 months, $44k |
| **Quality-Focused** | Lowest risk | Quality-heavy weights | 13 sites, 24 months, $48k, 12% risk |
| **Diversity-Maximized** | Most geographic spread | Diversity-heavy weights | 19 sites, 25 months, 8 countries |
| **Balanced** | Even trade-offs | Equal weights across all | 14 sites, 23 months, $46k |
| **Hybrid-Speed-Quality** | Fast + safe | Speed + Quality combined | 12 sites, 23 months, low risk |
| **Hybrid-Cost-Diversity** | Cheap + diverse | Cost + Diversity combined | 17 sites, 26 months, 9 countries |

### How Strategy Selection Works

For each strategy:
1. **Calculate weighted sum** for every solution in the Pareto front:
   ```
   weighted_sum = Σ(normalized_objective_i × weight_i)
   ```
2. **Select the solution** with the **minimum** weighted sum
3. **Validate constraints** before returning
4. **Package result** with scores, metrics, and selected sites

This means one NSGA-2 run generates 7 ready-to-use portfolios in ~15 seconds.

---

## 7. Algorithm Configuration & Key Formulas

### 7.1 Algorithm Parameters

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

### 7.2 Key Formulas

#### Timeline Objective (LPI - Last Patient In)
```
LPI = (target_enrollment / (avg_enrollment_rate × num_sites)) + 3 months
```
*Lower is better. Measures how quickly sites can enroll all required patients.*

#### Cost Objective
```
cost_per_patient = Σ(site_cost_i × patients_enrolled_i) / total_patients
```
*Lower is better. Weighted average cost across all selected sites.*

#### Quality/Risk Objective
```
risk = risk_percentile(selected_sites)
```
*Lower is better. Based on historical site performance (0-100%).*

#### Diversity Index
```
diversity = √(num_regions × num_countries) / num_sites
```
*Higher is better (but we minimize in algorithm by negating). Encourages geographic spread.*

#### Weighted Strategy Selection
```
For each solution in Pareto front:
    weighted_sum = Σ(normalized_objective_i × weight_i)
    
best_solution = argmin(weighted_sum)
```
*This is how we select one portfolio per strategy from the Pareto front.*

---

## 8. Performance & Scalability

### Typical Execution Profile

| Metric | Value | Details |
|--------|-------|---------|
| **Input** | 100 sites, 7 constraints | From database |
| **Processing** | 200 generations × 100 individuals | = 20,000 evaluations |
| **Pareto Front Size** | 20-50 solutions | Non-dominated solutions |
| **Output** | 7 strategy portfolios | One per business strategy |
| **Total Time** | 12-18 seconds | On typical hardware |

### Scalability

| Factor | Tested Range | Performance |
|--------|--------------|-------------|
| **Number of Sites** | 50-200 sites | Linear scaling (50 sites: 8s, 200 sites: 25s) |
| **Constraints** | 5-15 constraints | Negligible impact on runtime |
| **Strategies** | 1-20 strategies | No impact (applied post-optimization) |
| **Generations** | 100-500 | Linear scaling (200 gens: 15s, 500 gens: 35s) |

**Key Insight:** You can add unlimited strategies without re-running optimization — they're applied to the existing Pareto front.

---

## 9. Complete Example Walkthrough

### Scenario
**MedPharm Inc.** needs sites for a Phase 3 oncology trial with 590 patients.

### Input Parameters
```json
{
  "target_enrollment": 590,
  "max_cost_per_patient": 55000,
  "max_timeline_months": 28,
  "min_diversity": 0.15,
  "max_risk_percentile": 25,
  "required_countries": ["USA", "Germany", "Japan"],
  "available_sites": 87
}
```

### NSGA-2 Execution
- **Step 1:** Load 87 sites from database (0.5s)
- **Step 2:** Run NSGA-2 for 200 generations (14s)
- **Step 3:** Extract 32 Pareto-optimal solutions
- **Step 4:** Apply 7 strategy weights and validate

### Output: 7 Portfolio Options

| Strategy | Sites | Timeline | Cost/Patient | Risk | Countries | Regions |
|----------|-------|----------|--------------|------|-----------|---------|
| **Speed-Optimized** | 11 | 22 mo | $51,000 | 18% | 5 | 8 |
| **Cost-Optimized** | 16 | 26 mo | $44,000 | 22% | 7 | 12 |
| **Quality-Focused** | 13 | 24 mo | $48,000 | 12% | 6 | 10 |
| **Diversity-Maximized** | 19 | 25 mo | $47,500 | 19% | 9 | 15 |
| **Balanced** | 14 | 23 mo | $46,000 | 16% | 6 | 11 |
| **Hybrid-Speed-Quality** | 12 | 23 mo | $49,500 | 14% | 5 | 9 |
| **Hybrid-Cost-Diversity** | 17 | 26 mo | $45,000 | 20% | 8 | 13 |

### Decision Process
1. **Leadership review:** Quality-Focused and Speed-Optimized are shortlisted
2. **Risk analysis:** Quality-Focused portfolio has 12% risk vs 18% for Speed-Optimized
3. **Final decision:** **Quality-Focused** selected because:
   - Oncology trials have high regulatory scrutiny (low risk critical)
   - 24-month timeline is acceptable vs 22-month alternative
   - Budget within limits ($48k vs $55k max)

### Business Impact
- **Time saved:** 3 weeks vs manual selection process
- **Cost savings:** $2,000/patient vs initial budget
- **Risk reduction:** 12% risk vs 20% typical benchmark
- **Confidence:** Mathematical proof of optimality

---

## Summary

**NSGA-2 provides:**
- ✅ **Multi-objective optimization** balancing speed, cost, quality, and diversity
- ✅ **Multiple optimal solutions** (Pareto front) in one run
- ✅ **7 business strategies** automatically generated
- ✅ **Fast execution** (~15 seconds for 100 sites)
- ✅ **Constraint handling** ensures all solutions are feasible
- ✅ **Scalable** to 200+ sites without performance issues

**Use it when:** You need to select clinical trial sites with competing objectives and want to explore multiple optimal trade-offs quickly.

---