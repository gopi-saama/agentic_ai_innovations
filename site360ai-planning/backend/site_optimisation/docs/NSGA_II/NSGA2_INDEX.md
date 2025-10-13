# NSGA-2 Optimization Documentation Index

## 📚 Documentation Suite

This directory contains comprehensive documentation on the NSGA-2 (Non-dominated Sorting Genetic Algorithm II) optimization system used for clinical trial site selection.

---

## 🎯 Start Here

### For Executives & Business Users
**→ [NSGA2_EXECUTIVE_SUMMARY.md](./NSGA2_EXECUTIVE_SUMMARY.md)**
- High-level overview in plain language
- Business value and use cases
- Sample outputs and real-world examples
- **Reading Time:** 5 minutes

### For Technical Users & Developers
**→ [NSGA2_OPTIMIZATION_GUIDE.md](./NSGA2_OPTIMIZATION_GUIDE.md)**
- Complete technical reference
- Algorithm details and formulas
- Code architecture and API integration
- Configuration and debugging
- **Reading Time:** 15-20 minutes

### For Visual Learners
**→ [NSGA2_FLOW_DIAGRAM.md](./NSGA2_FLOW_DIAGRAM.md)**
- Process flow diagrams
- Generation loop visualization
- Data flow through system
- Multi-objective vs single-objective comparison
- **Reading Time:** 10 minutes

---

## 📖 Documentation Map

```
NSGA2 Optimization Docs
│
├─ NSGA2_EXECUTIVE_SUMMARY.md
│  ├─ What We Do (30-second overview)
│  ├─ Why NSGA-2? (advantages)
│  ├─ The Process (high-level flow)
│  ├─ 7 Strategies (with weights)
│  ├─ Sample Output (JSON example)
│  ├─ Constraints (hard requirements)
│  ├─ Algorithm Configuration
│  ├─ Advantages Over Other Methods
│  ├─ Key Formulas (simplified)
│  ├─ Real-World Example
│  └─ Quick Start Commands
│
├─ NSGA2_OPTIMIZATION_GUIDE.md
│  ├─ Overview & Introduction
│  ├─ Optimization Objectives (detailed)
│  │  ├─ Timeline (LPI calculation)
│  │  ├─ Cost (per patient)
│  │  ├─ Quality (risk profile)
│  │  └─ Diversity (geographic spread)
│  ├─ Constraints (7 types explained)
│  ├─ Algorithm Configuration (parameters)
│  ├─ Genetic Operators (sampling, crossover, mutation)
│  ├─ Complete Optimization Flow
│  │  ├─ Step 1: Initialize Optimizer
│  │  ├─ Step 2: Run NSGA-2 to Generate Pareto Front
│  │  ├─ Step 3: Apply Strategy Weights
│  │  └─ Step 4: Validate Constraints
│  ├─ Output: Portfolio Candidate (structure)
│  ├─ Score Calculation (formulas)
│  ├─ Key Advantages
│  ├─ Execution Timeline (performance)
│  ├─ Algorithm Parameters Reference
│  ├─ API Integration
│  ├─ Code Architecture
│  ├─ Comparison: NSGA-2 vs Weighted Sum
│  └─ Debugging & Validation
│
└─ NSGA2_FLOW_DIAGRAM.md
   ├─ High-Level Process Flow
   │  ├─ Input Phase
   │  ├─ Optimization Phase
   │  ├─ Strategy Selection Phase
   │  └─ Output Phase
   ├─ Detailed: NSGA-2 Generation Loop
   │  ├─ Population Evaluation
   │  ├─ Non-Dominated Sorting
   │  ├─ Crowding Distance
   │  ├─ Selection
   │  ├─ Crossover
   │  ├─ Mutation
   │  └─ Combine & Truncate
   ├─ Pareto Front Visualization
   ├─ Multi-Objective vs Single-Objective
   ├─ Data Flow Through System
   └─ Summary: Key Phases
```

---

## 🎓 Learning Path

### Path 1: Quick Understanding (10 minutes)
1. Read **Executive Summary** introduction
2. Review **Flow Diagram** high-level process
3. Look at sample output in **Executive Summary**

**Outcome:** Understand what NSGA-2 does and why

---

### Path 2: Implementation Knowledge (30 minutes)
1. Read **Executive Summary** fully
2. Study **Optimization Guide** sections:
   - Objectives
   - Constraints
   - Complete Optimization Flow
3. Review **Flow Diagram** generation loop

**Outcome:** Can explain the system to stakeholders and understand code structure

---

### Path 3: Deep Technical Mastery (60 minutes)
1. Read **Optimization Guide** completely
2. Study **Flow Diagram** in detail
3. Review code files mentioned in guide:
   - `optimizer.py`
   - `problem.py`
   - `portfolio_service.py`
4. Run `backend/compare_optimizers.py`

**Outcome:** Can modify, debug, and optimize the system

---

## 🔍 Quick Reference

### Key Concepts

| Concept | Brief Description | Where to Learn More |
|---------|-------------------|---------------------|
| **NSGA-2** | Multi-objective genetic algorithm | Executive Summary → Why NSGA-2 |
| **Pareto Front** | Set of non-dominated trade-off solutions | Flow Diagram → Pareto Front Visualization |
| **Strategy Weights** | Preferences for selecting from Pareto front | Optimization Guide → Step 3 |
| **Non-dominated Sorting** | Ranking solutions by Pareto dominance | Flow Diagram → Generation Loop |
| **Crowding Distance** | Measure of solution diversity | Flow Diagram → Generation Loop |
| **Portfolio Candidate** | Output structure with scores and metrics | Optimization Guide → Output section |

### Key Formulas

| Formula | Location |
|---------|----------|
| Timeline (LPI) Calculation | All docs → "Timeline Objective" |
| Diversity Index | All docs → "Diversity Objective" |
| Weighted Sum Selection | Optimization Guide → Step 3 |
| Score Normalization | Optimization Guide → Score Calculation |
| Composite Score | Optimization Guide → Output |

### Key Files

| File | Purpose | Line References in Docs |
|------|---------|------------------------|
| `optimizer.py` | NSGA-2 implementation | Optimization Guide → Code Architecture |
| `problem.py` | Objective & constraint definitions | Optimization Guide → Complete Flow → Step 2 |
| `portfolio_service.py` | High-level orchestration | Optimization Guide → Complete Flow |
| `strategies.py` | Strategy definitions & weights | Executive Summary → 7 Strategies |
| `optimization.py` (API) | REST endpoint | Optimization Guide → API Integration |
| `compare_optimizers.py` | NSGA-2 vs Weighted Sum comparison | Optimization Guide → Comparison section |

---

## 💡 Common Questions

### Q: How long does optimization take?
**A:** 12-18 seconds for 100 sites, 200 generations. See **Executive Summary → Performance Metrics**

### Q: How many portfolios do we get?
**A:** 7 portfolios (one per strategy). See **Executive Summary → 7 Strategies**

### Q: What if I want to add a new strategy?
**A:** Add to `strategies.py`, no re-optimization needed. See **Optimization Guide → Step 3**

### Q: Can I change the constraints?
**A:** Yes, via API request body. See **Optimization Guide → API Integration**

### Q: What's the difference between NSGA-2 and Weighted Sum?
**A:** See **Optimization Guide → Comparison: NSGA-2 vs Weighted Sum**

### Q: How do I debug if optimization fails?
**A:** See **Optimization Guide → Debugging & Validation**

### Q: What does "Pareto-optimal" mean?
**A:** See **Executive Summary → What Makes a Solution Optimal**

### Q: How are scores calculated?
**A:** See **Optimization Guide → Score Calculation**

---

## 🛠️ Practical Guides

### Running Optimization

```bash
# Via API
curl -X POST http://localhost:8000/api/optimize \
  -H "Content-Type: application/json" \
  -d '{"constraints": {...}}'

# Via Python
from backend.site_optimisation.core.portfolio_service import run_optimizations
portfolios = await run_optimizations(sites, constraints)
```

See **Optimization Guide → API Integration** for full details.

### Comparing Optimizers

```bash
python -m backend.compare_optimizers
```

See **Optimization Guide → Comparison** section.

### Modifying Strategy Weights

Edit `backend/site_optimisation/core/strategies.py`:

```python
Strategy(
    name="Custom-Strategy",
    weights=OptimizationWeights(
        timeline=3.0,
        cost=2.0,
        quality=2.5,
        diversity=1.5
    ),
    color="#abc123"
)
```

See **Optimization Guide → Step 3** for details on how weights are used.

---

## 🏗️ System Architecture Quick View

```
API Layer (optimization.py)
    ↓
Service Layer (portfolio_service.py)
    ↓
Optimizer (optimizer.py)
    ↓
Problem Definition (problem.py)
    ↓
Pymoo NSGA-2 Library
    ↓
Pareto Front Result
    ↓
Strategy Selection
    ↓
Portfolio Candidates (JSON Response)
```

See **Flow Diagram → Data Flow Through System** for detailed view.

---

## 📊 Document Comparison

| Aspect | Executive Summary | Optimization Guide | Flow Diagram |
|--------|------------------|-------------------|--------------|
| **Target Audience** | Business users, executives | Developers, technical users | Visual learners, all levels |
| **Detail Level** | High-level | Deep technical | Medium with visuals |
| **Code Examples** | Minimal | Extensive | None |
| **Formulas** | Simplified | Complete | Referenced |
| **Diagrams** | Few | None | Extensive |
| **Reading Time** | 5 min | 20 min | 10 min |
| **Best For** | Understanding "what" and "why" | Understanding "how" | Understanding flow |

---

## 📝 Updates & Maintenance

### Document Version
- **Created:** January 2025
- **Last Updated:** January 2025
- **Version:** 1.0

### Change Log
- Initial documentation suite created
- Covers NSGA-2 implementation as of January 2025

### Related Documentation
- **What-If Analysis:** `what_if_docs/new_impl_strategy/`
- **Quick Start Guides:** `what_if_docs/docs/`
- **Implementation Details:** `backend/site_optimisation/README.md` (if exists)

---

## 🚀 Next Steps

After reading these docs, you can:

1. **Use the API** — Make optimization requests via REST endpoint
2. **Modify Strategies** — Add/edit strategy weights
3. **Adjust Parameters** — Tune algorithm configuration
4. **Compare Methods** — Run comparison script
5. **Debug Issues** — Follow debugging guide
6. **Extend System** — Add new objectives or constraints

For hands-on learning, start with the **Quick Start** section in the **Executive Summary**.

---

## 📬 Feedback

If you have questions or find areas that need clarification:
1. Check the **Common Questions** section above
2. Search within the documents (all are text-based and searchable)
3. Review the code files referenced in **Code Architecture**

---

**Happy optimizing! 🎯**
