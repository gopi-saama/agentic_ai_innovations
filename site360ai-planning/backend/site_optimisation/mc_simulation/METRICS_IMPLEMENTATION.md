# MC Simulator - Comprehensive Metrics Implementation

## Overview

The Monte Carlo simulator has been enhanced to calculate and track 5 comprehensive metrics across all simulations, with constraint checking and baseline comparison.

## Constraints

The following constraints are defined in `scenarios.py`:

```python
MAX_COST_PER_PATIENT = 55000.0
MAX_TIMELINE_MONTHS = 28.0
MIN_DIVERSITY_SCORE = 0.15
MAX_QUALITY_RISK_PERCENTILE = 25.0
TARGET_ENROLLMENT = 590
```

## Metrics Tracked

### 1. Cost Per Patient
- **Calculation**: Total cost / Total patients enrolled
- **Constraint**: Must be ≤ $55,000
- **Purpose**: Ensures cost efficiency per enrolled patient

### 2. Timeline (months)
- **Calculation**: Number of months to reach target enrollment
- **Constraint**: Must be ≤ 28 months
- **Purpose**: Ensures timely trial completion

### 3. Diversity Index
- **Calculation**: `sqrt(num_regions × num_countries) / num_sites`
- **Constraint**: Must be ≥ 0.15
- **Purpose**: Ensures geographic diversity across trial sites
- **Note**: Uses the same formula as the optimization module for consistency

### 4. Quality Risk Percentile
- **Calculation**: Average dropout risk × 100
- **Constraint**: Must be ≤ 25%
- **Purpose**: Ensures low-risk site selection
- **Note**: Uses dropout_risk as a proxy for overall quality risk

### 5. Enrollment
- **Calculation**: Total patients enrolled by trial completion
- **Constraint**: Must be ≥ 590 patients
- **Purpose**: Ensures target enrollment is met

## Changes Made

### 1. Updated `simulator.py`

#### Modified `run_single_simulation()`:
- **Returns**: Now returns 6 values instead of 2:
  ```python
  (timeline, total_cost, cost_per_patient, diversity, quality_risk, enrollment)
  ```
- **Added methods**:
  - `_calculate_diversity()`: Computes diversity index from active sites
  - `_calculate_quality_risk()`: Computes average quality risk percentile

#### Modified `run_monte_carlo()`:
- **Returns**: Now returns 6 lists instead of 2:
  ```python
  (timeline_results, cost_results, cost_per_patient_results, 
   diversity_results, quality_risk_results, enrollment_results)
  ```

### 2. Updated `scenarios.py`

#### Enhanced `SimulationResult` dataclass:
- **New fields** for raw results:
  - `cost_per_patient_results: List[float]`
  - `diversity_results: List[float]`
  - `quality_risk_results: List[float]`
  - `enrollment_results: List[int]`

- **New fields** for median values:
  - `median_cost_per_patient: float`
  - `median_diversity: float`
  - `median_quality_risk: float`
  - `median_enrollment: float`

- **New fields** for impact vs baseline:
  - `cost_per_patient_impact: Optional[float]`
  - `diversity_impact: Optional[float]`
  - `quality_risk_impact: Optional[float]`
  - `enrollment_impact: Optional[float]`

- **New methods**:
  - `meets_constraints() -> bool`: Checks if all constraints are met
  - `get_constraint_violations() -> Dict`: Returns detailed violation information

#### Updated `ScenarioRunner`:
- All scenario methods now handle 6 return values from simulator
- `_create_result()` now accepts and processes all 6 metrics
- Calculates impact for all metrics when baseline is available

## Usage Example

```python
from site_optimisation.mc_simulation.scenarios import ScenarioRunner
import pandas as pd

# Prepare sites data
sites_df = pd.DataFrame([...])

# Initialize runner
runner = ScenarioRunner(
    sites_df=sites_df,
    patients_target=590,
    n_simulations=1000,
    max_months=120
)

# Run baseline
baseline = runner.run_baseline()

# Check constraint compliance
print(f"Meets constraints: {baseline.meets_constraints}")
print(f"Violations: {baseline.get_constraint_violations()}")

# View all metrics
print(f"Cost per patient: ${baseline.median_cost_per_patient:,.0f}")
print(f"Timeline: {baseline.median_timeline:.1f} months")
print(f"Diversity: {baseline.median_diversity:.3f}")
print(f"Quality risk: {baseline.median_quality_risk:.1f}%")
print(f"Enrollment: {baseline.median_enrollment:.0f}")

# Run scenario and compare
scenario = runner.run_site_dropout(n_sites_dropped=10)
print(f"Timeline impact: {scenario.timeline_impact:+.1f} months")
print(f"Diversity impact: {scenario.diversity_impact:+.3f}")
```

## Baseline vs Scenario Analysis

The simulator automatically calculates impact for all metrics when comparing scenarios to baseline:

- **Positive impact** values indicate an increase (worse for cost, timeline, quality_risk; better for diversity, enrollment)
- **Negative impact** values indicate a decrease (better for cost, timeline, quality_risk; worse for diversity, enrollment)

## Test Script

Run the test script to verify implementation:

```bash
cd backend
python test_mc_metrics.py
```

This will:
1. Create sample site data
2. Run baseline simulation
3. Run multiple scenarios
4. Display all 5 metrics with constraint compliance
5. Show impact vs baseline for each scenario

## Integration with Optimization Module

The diversity calculation uses the same formula as the optimization module (`optimization/problem.py`):

```python
diversity_index = sqrt(regions × countries) / num_sites
```

This ensures consistency between optimization and simulation results.

## Future Enhancements

Potential improvements:
1. Add more sophisticated quality risk calculation using multiple risk factors
2. Support custom constraint values per simulation
3. Add percentile analysis (P25, P75) for all metrics
4. Generate risk heatmaps showing constraint violation probabilities
5. Support multi-objective constraint optimization

## Notes

- Simulations that fail to meet target enrollment return `None` for all metrics
- Budget-capped simulations that exceed budget also return `None` for all metrics
- Constraint checking is informational only - simulations still run to completion regardless of violations
