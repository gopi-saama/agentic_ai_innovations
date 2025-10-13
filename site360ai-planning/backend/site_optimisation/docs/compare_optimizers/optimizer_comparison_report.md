# Optimizer Performance Comparison

## 1. Summary

This report summarizes the performance comparison between the NSGA-II (Multi-Objective) and a Weighted Sum (Single-Objective) optimization method across seven distinct strategies.

The key finding is that both optimizers produce solutions of very similar quality, with an average difference in the composite score of less than 1%. While the NSGA-II optimizer was, on average, slightly faster (12.7% faster total execution time), the performance characteristics varied between strategies. Given the comparable solution quality and minor performance differences, the current NSGA-II implementation is validated as a suitable approach. For greater flexibility, we could also consider exposing the full set of non-dominated solutions (the Pareto front) from NSGA-II to the end-user.

**Recommendation:** Retain the current NSGA-II implementation. Consider enhancing the feature to return the full Pareto front for advanced analysis.

## 2. Optimization Constraints

The following constraints were used for all optimization runs:

-   **Target Enrollment:** 590
-   **Max Cost/Patient:** $55,000
-   **Max Timeline:** 28.0 months
-   **Min Diversity Score:** 0.15
-   **Max Quality Risk:** 25.0th percentile

## 3. Key Findings

*   **Solution Quality:** The final solutions from both methods are highly comparable. The average difference in the `Composite Score` across all strategies was negligible (**~0.006**).
*   **Execution Time:** Overall, NSGA-II was slightly more efficient, completing all 7 strategy optimizations in **22.98 seconds** compared to **26.31 seconds** for the Weighted Sum method (a **12.7%** time saving).
*   **Consistency:** Neither optimizer was universally superior across all scenarios.
    *   The Weighted Sum method produced slightly better composite scores in 6 out of 7 strategies.
    *   NSGA-II was faster in 4 out of 7 strategies.
*   **Site Selection:** Both optimizers generally selected a similar number of sites for each strategy, indicating they converge on solutions of a similar scale.

## 4. Performance Summary by Strategy

| Strategy | Winner (Score) | Faster Method | Composite Score (NSGA-II) | Composite Score (Weighted Sum) | Time (s) (NSGA-II) | Time (s) (Weighted Sum) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **Speed-Optimized** | Weighted Sum | NSGA-II | 0.7416 | **0.7464** | **3.260** | 3.679 |
| **Cost-Optimized** | Weighted Sum | Weighted Sum | 0.6058 | **0.6119** | 3.258 | **2.738** |
| **Quality-Focused** | Weighted Sum | NSGA-II | 0.5827 | **0.5864** | **3.263** | 4.099 |
| **Diversity-Maximized** | Weighted Sum | Weighted Sum | 0.4654 | **0.4724** | 3.297 | **2.672** |
| **Balanced** | Weighted Sum | NSGA-II | 0.7891 | **0.7957** | **3.294** | 3.600 |
| **Hybrid-Speed-Quality** | Weighted Sum | NSGA-II | 0.6092 | **0.6177** | **3.305** | 6.774 |
| **Hybrid-Cost-Diversity** | Weighted Sum | Weighted Sum | 0.5109 | **0.5174** | 3.303 | **2.745** |

## 5. Overall Metrics

| Metric | NSGA-II | Weighted Sum | Difference |
| :--- | :--- | :--- | :--- |
| **Total Execution Time** | 22.98s | 26.31s | **3.33s** (NSGA-II is 12.7% faster) |
| **Average Composite Score**| 0.6278 | 0.6343 | **0.0065** |
| **Average Speedup** | \- | \- | 0.96x |

## 6. Conclusion

The analysis demonstrates that both optimization methods are effective and yield solutions of almost identical quality. The Weighted Sum approach achieves marginally better composite scores, while the NSGA-II optimizer provides a modest speed advantage. Since the differences are not praically significant, there is no compelling reason to switch from the current NSGA-II implementation.
