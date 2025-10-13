# NSGA-2 Optimization Flow Diagram

## High-Level Process Flow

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

## Detailed: NSGA-2 Generation Loop

```
Generation N
════════════════════════════════════════════════════════════════

┌─────────────────────────────────────────────────────────────┐
│  CURRENT POPULATION (100 individuals)                       │
│                                                             │
│  Individual = Binary vector [0,1,0,1,1,0,...]               │
│  Length = Number of available sites                         │
│  1 = Site selected, 0 = Site not selected                   │
└─────────────────────────────────────────────────────────────┘
                            ▼
        ┌───────────────────────────────────┐
        │  EVALUATE EACH INDIVIDUAL         │
        └───────────────────────────────────┘
                            ▼
    For each individual [0,1,0,1,1,0,...]:
        ▼
    ┌─────────────────────────────────────────┐
    │  Extract Selected Sites                 │
    │  Sites = [Site_2, Site_4, Site_5]       │
    └─────────────────────────────────────────┘
                            ▼
    ┌─────────────────────────────────────────┐
    │  Calculate Portfolio Metrics            │
    │  • Total enrollment capacity            │
    │  • Average cost per patient             │
    │  • Average enrollment rate              │
    │  • Risk profile (avg deviation)         │
    │  • Diversity index                      │
    │  • Projected LPI                        │
    └─────────────────────────────────────────┘
                            ▼
    ┌─────────────────────────────────────────┐
    │  Calculate 4 Objectives (normalized)    │
    │  f1 = Timeline (0-1, minimize)          │
    │  f2 = Cost (0-1, minimize)              │
    │  f3 = Quality/Risk (0-1, minimize)      │
    │  f4 = Diversity (0-1, minimize inverted)│
    └─────────────────────────────────────────┘
                            ▼
    ┌─────────────────────────────────────────┐
    │  Check 7 Constraints                    │
    │  g1: Cost ≤ max_cost                    │
    │  g2: Timeline ≤ max_timeline            │
    │  g3: Diversity ≥ min_diversity          │
    │  g4: Risk ≤ max_risk                    │
    │  g5: Enrollment ≥ target                │
    │  g6: Required countries present         │
    │  g7: Required regions present           │
    │  → Constraint violation score           │
    └─────────────────────────────────────────┘
                            ▼
        ┌───────────────────────────────────┐
        │  NON-DOMINATED SORTING            │
        └───────────────────────────────────┘
                            ▼
    Rank 1: Non-dominated solutions (Pareto front)
    Rank 2: Dominated by Rank 1 only
    Rank 3: Dominated by Rank 1 & 2
    ...
                            ▼
        ┌───────────────────────────────────┐
        │  CROWDING DISTANCE                │
        └───────────────────────────────────┘
                            ▼
    For each rank, calculate crowding distance:
    • Measures density of solutions around each point
    • Higher distance = more isolated = more diverse
    • Boundary solutions get ∞ distance
                            ▼
        ┌───────────────────────────────────┐
        │  SELECTION (Tournament)           │
        └───────────────────────────────────┘
                            ▼
    Select parents based on:
    1. Lower rank (better)
    2. If same rank, higher crowding distance (more diverse)
                            ▼
        ┌───────────────────────────────────┐
        │  CROSSOVER (Uniform)              │
        └───────────────────────────────────┘
                            ▼
    Parent 1: [0,1,0,1,1,0,1,0]
    Parent 2: [1,0,1,1,0,0,1,1]
    Mask:     [0,1,0,1,0,1,0,1]
                            ▼
    Child:    [1,1,1,1,1,0,1,1]
                            ▼
        ┌───────────────────────────────────┐
        │  MUTATION (Bit-flip, 10% prob)    │
        └───────────────────────────────────┘
                            ▼
    For each bit in child:
        if random() < 0.1:
            flip bit (0→1 or 1→0)
                            ▼
        ┌───────────────────────────────────┐
        │  COMBINE PARENTS + OFFSPRING      │
        │  Total: 200 individuals           │
        └───────────────────────────────────┘
                            ▼
        ┌───────────────────────────────────┐
        │  TRUNCATE TO 100                  │
        │  Keep best based on rank+crowd    │
        └───────────────────────────────────┘
                            ▼
                    Generation N+1
```

---

## Pareto Front Visualization (Conceptual)

```
2D Example: Cost vs Timeline Trade-off
(In reality: 4D objective space)

Cost per Patient ($)
    ▲
60k │                             
    │                             
55k │        ● Pareto Front       
    │      ●   (Non-dominated)    
50k │    ●                        
    │  ●       ×                  
45k │●           × Dominated      
    │  ×     ×     Solutions      
40k │    ×     ×                  
    │      ×     ×                
35k │        ×                    
    └──────────────────────────────► Timeline (months)
       20   22   24   26   28   30

● = Pareto-optimal (non-dominated)
× = Dominated (worse on all/some objectives)

Trade-offs on Pareto Front:
• Left solutions: Fast but expensive
• Right solutions: Slow but cheap
• Middle solutions: Balanced

Strategy weights select ONE solution from the front.
```

---

## Multi-Objective vs Single-Objective Comparison

### NSGA-2 (Multi-Objective)
```
    ┌─────────────────────────────────┐
    │  Objective 1: Timeline          │
    │  Objective 2: Cost              │
    │  Objective 3: Quality           │
    │  Objective 4: Diversity         │
    │                                 │
    │  Evaluated INDEPENDENTLY        │
    └─────────────────────────────────┘
                  ▼
    ┌─────────────────────────────────┐
    │  Find ALL trade-off solutions   │
    │  (Pareto Front)                 │
    └─────────────────────────────────┘
                  ▼
    ┌─────────────────────────────────┐
    │  Apply weights POST-optimization│
    │  to select best for each        │
    │  strategy                       │
    └─────────────────────────────────┘
```

### Weighted Sum (Single-Objective)
```
    ┌─────────────────────────────────┐
    │  Objective 1 × Weight 1         │
    │  Objective 2 × Weight 2         │
    │  Objective 3 × Weight 3         │
    │  Objective 4 × Weight 4         │
    │                                 │
    │  Combined into SINGLE objective │
    └─────────────────────────────────┘
                  ▼
    ┌─────────────────────────────────┐
    │  Find ONE optimal solution      │
    │  for the weighted combination   │
    └─────────────────────────────────┘
                  ▼
    ┌─────────────────────────────────┐
    │  Different weights = different  │
    │  optimization run required      │
    └─────────────────────────────────┘
```

**Key Difference:** NSGA-2 finds trade-offs first, applies weights later. Weighted Sum combines objectives upfront, finds single solution.

---

## Data Flow Through System

```
┌──────────────────────────────────────────────────────────────┐
│                         DATABASE LAYER                       │
└──────────────────────────────────────────────────────────────┘
                            ▼
                    [Site Records]
                    • site_id
                    • name, country, region
                    • enrollment_capacity
                    • cost_per_patient
                    • enrollment_rate
                    • deviation_rate
                            ▼
┌──────────────────────────────────────────────────────────────┐
│                         API LAYER                            │
│  POST /api/optimize                                          │
│  Body: { constraints: {...} }                                │
└──────────────────────────────────────────────────────────────┘
                            ▼
┌──────────────────────────────────────────────────────────────┐
│                      SERVICE LAYER                           │
│  portfolio_service.run_optimizations()                       │
└──────────────────────────────────────────────────────────────┘
                            ▼
┌──────────────────────────────────────────────────────────────┐
│                    OPTIMIZER LAYER                           │
│  PortfolioOptimizer.optimize_for_strategy()                  │
└──────────────────────────────────────────────────────────────┘
                            ▼
┌──────────────────────────────────────────────────────────────┐
│                     PROBLEM DEFINITION                       │
│  PortfolioOptimizationProblem._evaluate()                    │
│  • Calculate objectives                                      │
│  • Check constraints                                         │
└──────────────────────────────────────────────────────────────┘
                            ▼
┌──────────────────────────────────────────────────────────────┐
│                      PYMOO LIBRARY                           │
│  NSGA2.run() → minimize()                                    │
│  • Genetic algorithm execution                               │
│  • Returns Result with Pareto front                          │
└──────────────────────────────────────────────────────────────┘
                            ▼
┌──────────────────────────────────────────────────────────────┐
│                    STRATEGY SELECTION                        │
│  _select_best_from_pareto_front()                            │
│  • Apply strategy weights                                    │
│  • Select best matching solution                             │
└──────────────────────────────────────────────────────────────┘
                            ▼
┌──────────────────────────────────────────────────────────────┐
│                    RESPONSE FORMATION                        │
│  PortfolioCandidate objects                                  │
│  • id, name, color                                           │
│  • sites: List[Site]                                         │
│  • scores: PortfolioScores                                   │
│  • metrics: PortfolioMetrics                                 │
└──────────────────────────────────────────────────────────────┘
                            ▼
                    [JSON Response]
                    Sent to Frontend
```

---

## Summary: Key Phases

| Phase | Purpose | Duration | Output |
|-------|---------|----------|--------|
| **1. Initialization** | Load data, set up problem | <1s | Problem definition |
| **2. NSGA-2 Optimization** | Find Pareto front | 5-15s | 20-50 non-dominated solutions |
| **3. Strategy Selection** | Apply weights to select best | <1s | 1 portfolio per strategy |
| **4. Validation** | Check constraints | <1s | Valid portfolios only |
| **5. Response** | Format and return | <1s | JSON response |

**Total Time:** ~7-20 seconds for complete optimization across all strategies.
