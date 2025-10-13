# Monte Carlo Simulation - Architecture

## 📋 Table of Contents

1. [Overview](#overview)
2. [High-Level Architecture](#high-level-architecture)
3. [Data Flow Pipeline](#data-flow-pipeline)
4. [Phase 1: Data Preparation](#phase-1-data-preparation)
5. [Phase 2: Scenario Configuration](#phase-2-scenario-configuration)
6. [Phase 3: Simulation Engine](#phase-3-simulation-engine)
7. [Phase 4: Statistics Aggregation](#phase-4-statistics-aggregation)
8. [Key Algorithms](#key-algorithms)
9. [Randomness & Determinism](#randomness--determinism)

---

## Overview

The Monte Carlo (MC) Simulation system performs probabilistic analysis of clinical trial scenarios by running thousands of simulations to understand the distribution of possible outcomes.

### Core Purpose

- **Risk Assessment**: Quantify probability distributions for timeline, cost, and quality metrics
- **Scenario Analysis**: Compare baseline vs. what-if scenarios (site dropouts, budget cuts, etc.)
- **Decision Support**: Provide confidence intervals and success probabilities

---

## High-Level Architecture

The MC Simulation system follows a layered architecture with clear separation of concerns:

![MC Simulation Architecture](../docs/images/high-level-architecture.png)

**Architecture Layers:**

1. **Data Layer**: PostgreSQL database stores optimization strategies and site data
2. **Conversion Layer**: Transforms database format to simulation-ready format with normalization and validation
3. **Scenario Layer**: ScenarioRunner applies modifications (dropouts, budget cuts) to create what-if scenarios
4. **Simulation Layer**: TrialSimulator executes 1000 Monte Carlo iterations with month-by-month progression
5. **Analysis Layer**: Statistics aggregation and baseline comparison for decision support

---

## Data Flow Pipeline

The data flows through multiple layers with clear transformations at each stage:

![Data Flow Pipeline](../docs/images/dataflow-pipeline.png)

**Flow Description:**
1. API receives simulation request with strategy_id and run_id
2. Database returns optimization strategy with site data and constraints
3. Converter normalizes enrollment rates and calculates default values
4. ScenarioRunner initializes with prepared DataFrame
5. Simulator executes 1000 Monte Carlo iterations
6. Each iteration runs month-by-month until target or timeout
7. Results aggregate into statistics with baseline comparison

---

## Phase 1: Data Preparation

### 1.1 Input Format (Database)

```json
{
  "id": "tropion-005",
  "name": "UCLA",
  "country": "United States",
  "region": "North America",
  "enrollment_capacity": 22,
  "historical_performance": {
    "data_quality": 0.96,
    "enrollment_rate": 0.89,
    "cost_per_patient": 71000,
    "nsclc_throughput": 0.85,
    "protocol_adherence": 0.94,
    "time_to_first_patient": 50
  },
  "capabilities": {
    "ild_management": 0.94,
    "molecular_testing": 0.93,
    "imaging_reliability": 0.92,
    "docetaxel_competence": 0.91
  },
  "risk_profile": {
    "dropout_risk": 0.07,
    "deviation_rate": 0.06,
    "financial_risk": 0.03,
    "regulatory_risk": 0.04
  },
  "coordinates": {
    "lat": 34.0522,
    "lng": -118.2437
  },
  "avg_trial_duration": 18.0
}
```

### 1.2 Conversion Process (`data_converter.py`)

**Enrollment Rate Normalization** (lines 37-54):

```python
enrollment_rate = hist_perf.get('enrollment_rate', 0)
enrollment_capacity = site.get('enrollment_capacity', 1)

if enrollment_rate > 1:
    # Convert patients/month to probability
    enrollment_probability = min(enrollment_rate / enrollment_capacity, 1.0)
    # Example: 3.5 patients/month ÷ 100 capacity = 0.035
else:
    # Already probability, use as-is
    enrollment_probability = enrollment_rate
```

**Default Value Calculation** (lines 57-76):

```python
# Cost per patient by region
if cost_per_patient is None:
    region_cost_map = {
        'North America': 6000,
        'Europe': 5500,
        'Asia': 4000,
        # ...
    }
    cost_per_patient = region_cost_map.get(region, 5000)

# Dropout risk from operational risk
if dropout_risk is None:
    dropout_risk = operational_risk * 1.5
```

### 1.3 Output Format (Simulation-Ready)

```python
{
    'id': 101,
    'enrollment_rate': 0.035,      # Probability [0-1]
    'enrollment_capacity': 100,     # Integer
    'cost_per_patient': 5000.0,    # Float
    'dropout_risk': 0.05,          # Probability [0-1]
    'avg_trial_duration': 18       # Months
}
```

---

## Phase 2: Scenario Configuration

### 2.1 Scenario Types & Precalculations

Each scenario type modifies the baseline configuration before simulation:

![Scenario Types and Precalculations](../docs/images/scenario-types-precalculations.png)

**Scenario Modifications:**
- **Site Dropout**: Removes N sites from DataFrame
- **Underperformance**: Reduces enrollment_rate by percentage
- **Regulatory Delay**: Creates activation delay mapping by country
- **Budget Cut**: Sets cost cap constraint
- **Increased Dropout**: Raises dropout_risk values
- **Supply Disruption**: Defines zero-enrollment month windows
- **Seasonal Variation**: Applies regional rate multipliers by month

### 2.2 Scenario Examples

#### Site Dropout (`scenarios.py` lines 186-208)

**Business Context**: Sites may unexpectedly withdraw from trials due to loss of principal investigator, institutional policy changes, or resource constraints. This scenario tests the strategy's resilience to losing a fixed number of sites at trial start.

**What-If Question**: "What happens if 3 of our selected sites drop out before the trial begins?"

**Calculation Steps**:
```python
# INPUT
initial_sites = 30            # Total sites in strategy
n_sites_dropped = 3           # Sites to remove
random_state = 42             # For reproducibility

# STEP 1: Random Site Selection
remaining_count = initial_sites - n_sites_dropped  # 30 - 3 = 27
modified_sites = sites_df.sample(n=remaining_count, random_state=random_state)
# Randomly selects 27 sites, removing 3

# STEP 2: Recalculate Total Capacity
original_capacity = sites_df['enrollment_capacity'].sum()      # e.g., 2000
remaining_capacity = modified_sites['enrollment_capacity'].sum() # e.g., 1850
capacity_loss = (original_capacity - remaining_capacity) / original_capacity * 100
# Example: (2000 - 1850) / 2000 = 7.5% capacity loss

# STEP 3: Run Monte Carlo Simulation
simulator = TrialSimulator(modified_sites, patients_target=590, max_months=120)
timeline, cost, ... = simulator.run_monte_carlo(n_simulations=1000)

# STEP 4: Calculate Impact vs Baseline
timeline_impact = np.median(timeline) - baseline_median_timeline
# Example: 26.5 - 24.0 = +2.5 months
cost_impact = np.median(cost) - baseline_median_cost
# Example: $29.2M - $28M = +$1.2M

# OUTPUT METRICS
success_rate = len(timeline) / 1000 * 100  # Percentage of successful runs
median_timeline = np.median(timeline)       # 50th percentile
p90_timeline = np.percentile(timeline, 90)  # 90th percentile (worst case)
```

**Expected Impact**: 
- Timeline increases due to reduced enrollment capacity
- Regional diversity may decrease if dropped sites were in unique locations
- Success rate may drop if remaining sites cannot compensate
- Typical impact: +2-4 months, +5-15% cost increase

---

#### Site Underperformance (`scenarios.py` lines 210-241)

**Business Context**: Sites often overestimate their enrollment capabilities during feasibility studies. Real-world performance may be 30-50% below projected rates due to competing trials, patient pool limitations, or operational inefficiencies.

**What-If Question**: "What if 50% of our sites only achieve 60% of their projected enrollment rates?"

**Calculation Steps**:
```python
# INPUT
total_sites = 30                      # Total sites in strategy
n_underperforming = 15                # 50% of sites
performance_reduction = 0.4           # 40% drop in enrollment rate
random_state = 1                      # For reproducibility

# STEP 1: Select Underperforming Sites
modified_sites = sites_df.copy()
underperforming_indices = modified_sites.sample(n=n_underperforming, random_state=random_state).index
# Randomly selects 15 sites

# STEP 2: Reduce Enrollment Rates
original_rates = modified_sites.loc[underperforming_indices, 'enrollment_rate'].copy()
modified_sites.loc[underperforming_indices, 'enrollment_rate'] *= (1 - performance_reduction)
# Example: 0.035 → 0.035 * 0.6 = 0.021 (40% drop)

# STEP 3: Calculate Monthly Pace Impact
# Original monthly pace per site: (capacity × rate) / duration
original_pace = (sites_df['enrollment_capacity'] * sites_df['enrollment_rate']) / sites_df['avg_trial_duration']
modified_pace = (modified_sites['enrollment_capacity'] * modified_sites['enrollment_rate']) / modified_sites['avg_trial_duration']
total_pace_reduction = original_pace.sum() - modified_pace.sum()
# Example: 32.8 patients/month → 27.1 patients/month = -5.7 patients/month

# STEP 4: Run Monte Carlo Simulation
simulator = TrialSimulator(modified_sites, patients_target=590, max_months=120)
timeline, cost, ... = simulator.run_monte_carlo(n_simulations=1000)

# STEP 5: Calculate Impact
timeline_impact = np.median(timeline) - baseline_median_timeline
# Example: 29 - 24 = +5 months
success_rate = len(timeline) / 1000 * 100
# Example: 850 / 1000 = 85% (down from 98%)
```

**Expected Impact**:
- Timeline extends significantly as fewer patients enroll each month
- Success rate may decrease if trial cannot meet target within max timeline
- Reveals which strategies have built-in buffer capacity
- Typical impact: +3-6 months, success rate drops by 10-20%

---

#### Regulatory Delay (`scenarios.py` lines 320-344)

**Business Context**: Country-specific regulatory approvals (ethics committees, IRB, data protection authorities) can cause unexpected delays. Some regions like APAC or certain European countries may require additional documentation or review cycles.

**What-If Question**: "What if regulatory approval in the United States is delayed by 2 months?"

**Calculation Steps**:
```python
# INPUT
delayed_country = 'United States'
delay_months = 2

# STEP 1: Identify Affected Sites
affected_sites = sites_df[sites_df['country'] == delayed_country]
affected_count = len(affected_sites)
affected_capacity = affected_sites['enrollment_capacity'].sum()
# Example: 12 sites in US with total capacity of 850 patients

# STEP 2: Calculate Enrollment Contribution
total_capacity = sites_df['enrollment_capacity'].sum()
contribution_percent = affected_capacity / total_capacity * 100
# Example: 850 / 2000 = 42.5% of total capacity

# STEP 3: Create Activation Delay Map
activation_delays = {delayed_country: delay_months}
# This will be passed to simulator to delay site activation

# STEP 4: Run Simulation with Delayed Activation
simulator = TrialSimulator(sites_df, patients_target=590, max_months=120)
timeline, cost, ... = simulator.run_monte_carlo(
    n_simulations=1000,
    activation_delay_months=activation_delays
)
# During simulation:
# - Month 0-1: Only non-US sites enroll (42.5% capacity unavailable)
# - Month 2+: All sites active including US sites

# STEP 5: Estimate Lost Enrollment
# Months lost = delay_months
# Monthly pace lost = (affected_capacity × avg_enrollment_rate) / avg_duration
lost_pace = (affected_capacity * 0.8) / 18  # Example: 37.8 patients/month
lost_patients = lost_pace * delay_months
# Example: 37.8 × 2 = ~76 patients not enrolled during delay

# STEP 6: Calculate Timeline Extension
# These patients must be enrolled later, extending timeline
timeline_impact = np.median(timeline) - baseline_median_timeline
# Example: 26 - 24 = +2 months
```

**Expected Impact**:
- Delayed start for sites in affected countries
- Other regions begin enrolling first, potentially changing diversity balance
- Timeline impact proportional to enrollment contribution of delayed region
- Typical impact: +1-3 months depending on region's enrollment capacity

---

#### Budget Cut (`scenarios.py` lines 346-374)

**Business Context**: Mid-trial budget reductions occur due to portfolio prioritization, sponsor financial challenges, or cost overruns in other programs. The trial must work within a reduced budget constraint or fail.

**What-If Question**: "Can we complete the trial if our budget is cut by 20%?"

**Calculation Steps**:
```python
# INPUT
budget_cut_percent = 0.2              # 20% reduction
baseline_median_cost = 28000000       # From baseline simulation

# STEP 1: Calculate Budget Cap
budget_cap = baseline_median_cost * (1 - budget_cut_percent)
# Example: $28M × (1 - 0.2) = $22.4M

# STEP 2: Calculate Patients Affordable
avg_cost_per_patient = baseline_median_cost / 590  # Target enrollment
# Example: $28M / 590 = $47,458 per patient
patients_affordable = budget_cap / avg_cost_per_patient
# Example: $22.4M / $47,458 = ~472 patients (shortfall of 118)

# STEP 3: Run Simulation with Budget Constraint
simulator = TrialSimulator(sites_df, patients_target=590, max_months=120)
timeline, cost, ... = simulator.run_monte_carlo(
    n_simulations=1000,
    budget_cap=budget_cap
)
# Each simulation tracks accumulated cost:
# - If total_cost > budget_cap before reaching target → FAILURE (return None)
# - If target reached within budget → SUCCESS (return metrics)

# STEP 4: Calculate Success Rate
successful_runs = len(timeline)  # Only successful runs return values
success_rate = successful_runs / 1000 * 100
# Example: 720 / 1000 = 72% success rate

# STEP 5: Analyze Failure Cases
failure_rate = 100 - success_rate
failed_simulations = 1000 - successful_runs
# Example: 280 simulations failed (28%)
# These represent scenarios where budget exhausted before reaching 590 patients

# OUTPUT METRICS
median_timeline = np.median(timeline) if timeline else None
median_cost = np.median(cost) if cost else None
# Note: Statistics only from successful runs
```

**Expected Impact**:
- Some simulations fail when budget is exhausted before reaching target
- Success rate is primary metric of concern
- May force early trial termination in worst-case scenarios
- Typical impact: Success rate drops from 95%+ to 60-80% with 20% cut

---

#### Increased Dropout (`scenarios.py` lines 402-428)

**Business Context**: Patient dropout can increase due to treatment side effects, protocol burden, competing trials, or COVID-like disruptions. Higher dropout rates directly reduce the effective enrollment pool.

**What-If Question**: "What if dropout risk increases by 15% across all sites due to treatment tolerability issues?"

**Calculation Steps**:
```python
# INPUT
dropout_increase_percent = 0.15       # 15% increase
original_dropout_risks = sites_df['dropout_risk'].copy()
# Example: [0.05, 0.03, 0.08, ...] annual dropout probabilities

# STEP 1: Increase Dropout Risk
modified_sites = sites_df.copy()
modified_sites['dropout_risk'] *= (1 + dropout_increase_percent)
# Example: 0.05 → 0.05 × 1.15 = 0.0575 (5.75% annual risk)

# STEP 2: Convert Annual → Monthly Risk
# Formula: P(monthly) = 1 - (1 - P(annual))^(1/12)
annual_risk = 0.0575
monthly_risk = 1 - (1 - annual_risk) ** (1/12)
# Example: 1 - (0.9425)^(1/12) = 0.00491 (0.491% per month)

# STEP 3: Calculate Expected Site Loss
total_sites = len(sites_df)
avg_monthly_risk = modified_sites['dropout_risk'].mean() / 12
expected_monthly_dropouts = total_sites * avg_monthly_risk
# Example: 30 sites × 0.00491 = 0.147 sites/month
trial_duration_est = 24  # months
expected_total_dropouts = expected_monthly_dropouts * trial_duration_est
# Example: 0.147 × 24 = ~3.5 sites lost over trial

# STEP 4: Run Monte Carlo Simulation
simulator = TrialSimulator(modified_sites, patients_target=590, max_months=120)
timeline, cost, ... = simulator.run_monte_carlo(n_simulations=1000)
# During each simulation:
# - Each month, each active site has Bernoulli trial: dropout_rolls < monthly_risk
# - If site drops out: is_active = False (no further enrollment)
# - Stochastic: different sites drop in each simulation iteration

# STEP 5: Calculate Impact
avg_active_sites_baseline = 28.5      # From baseline simulation
avg_active_sites_scenario = 25.2     # From this scenario
active_site_reduction = avg_active_sites_baseline - avg_active_sites_scenario
# Example: 28.5 - 25.2 = 3.3 fewer active sites on average

timeline_impact = np.median(timeline) - baseline_median_timeline
# Example: 28 - 24 = +4 months
```

**Expected Impact**:
- Sites become inactive during the trial, reducing enrollment capacity
- Timeline extends as effective site network shrinks
- Quality risk may increase if high-quality sites drop out
- Typical impact: +2-5 months, success rate drops by 5-10%

---

#### Supply Disruption (`scenarios.py` lines 430-461)

**Business Context**: Drug supply chain issues, manufacturing problems, or logistics delays can halt enrollment temporarily. This was common during COVID-19 and with novel therapies requiring complex manufacturing.

**What-If Question**: "What if drug supply is interrupted for 3 months starting at month 6?"

**Calculation Steps**:
```python
# INPUT
disruption_start_month = 6            # Start at month 6
disruption_duration_months = 3        # 3-month disruption

# STEP 1: Define Disruption Window
disruption_months = list(range(disruption_start_month, disruption_start_month + disruption_duration_months))
# disruption_months = [6, 7, 8]

# STEP 2: Calculate Lost Enrollment Opportunity
total_monthly_pace = sites_df['enrollment_capacity'].sum() * sites_df['enrollment_rate'].mean() / sites_df['avg_trial_duration'].mean()
# Example: 2000 × 0.8 / 18 = 88.9 patients/month
lost_enrollment_opportunity = total_monthly_pace * disruption_duration_months
# Example: 88.9 × 3 = 267 patients not enrolled during disruption

# STEP 3: Run Simulation with Supply Constraint
simulator = TrialSimulator(sites_df, patients_target=590, max_months=120)
timeline, cost, ... = simulator.run_monte_carlo(
    n_simulations=1000,
    supply_disruption_months=disruption_months
)
# During simulation:
# - Months 1-5: Normal enrollment (stochastic Poisson sampling)
# - Months 6-8: enrolled_per_site = 0 (forced zero enrollment)
# - Months 9+: Normal enrollment resumes

# STEP 4: Calculate Timeline Extension
baseline_median_timeline = 24         # From baseline
scenario_median_timeline = 27         # From this scenario
timeline_impact = scenario_median_timeline - baseline_median_timeline
# Example: 27 - 24 = +3 months

# STEP 5: Verify Minimum Extension
min_extension = disruption_duration_months
actual_extension = timeline_impact
# Note: actual_extension ≥ min_extension (always at least disruption length)
# Example: +3 months ≥ 3 months ✓

# STEP 6: Calculate Recovery Time
recovery_time = actual_extension - min_extension
# Example: 3 - 3 = 0 months additional recovery
# If recovery_time > 0: trial needs extra time beyond disruption to catch up
```

**Expected Impact**:
- No enrollment occurs during disruption window
- Timeline extends by at least the disruption duration
- Sites remain active but cannot enroll patients
- Typical impact: +3-4 months (minimum = disruption length)

---

#### Seasonal Variation (`scenarios.py` lines 463-497)

**Business Context**: Patient availability fluctuates seasonally due to holidays, vacation periods, and weather patterns. European and North American sites typically see 30-40% enrollment drops during winter holidays (December-February).

**What-If Question**: "How do winter holiday seasons in Europe and North America affect our timeline?"

**Calculation Steps**:
```python
# INPUT
affected_months = [11, 0, 1]          # Dec, Jan, Feb (0-indexed, 0=Jan)
affected_regions = ['Europe', 'North America']
enrollment_multiplier = 0.6           # 40% drop

# STEP 1: Identify Affected Sites
affected_mask = sites_df['region'].isin(affected_regions)
affected_sites = sites_df[affected_mask]
unaffected_sites = sites_df[~affected_mask]
# Example: 20 sites in EU/NA, 10 sites in Asia-Pacific

# STEP 2: Calculate Regional Contribution
affected_capacity = affected_sites['enrollment_capacity'].sum()
total_capacity = sites_df['enrollment_capacity'].sum()
affected_percent = affected_capacity / total_capacity * 100
# Example: 1400 / 2000 = 70% of capacity affected

# STEP 3: Create Seasonality Configuration
seasonality_config = {
    'months': affected_months,
    'regions': affected_regions,
    'multiplier': enrollment_multiplier
}

# STEP 4: Calculate Monthly Pace Reduction
normal_monthly_pace = (sites_df['enrollment_capacity'] * sites_df['enrollment_rate']) / sites_df['avg_trial_duration']
# During affected months:
affected_monthly_pace = normal_monthly_pace.copy()
affected_monthly_pace[affected_mask] *= enrollment_multiplier
# Example: EU/NA sites: 62 patients/month → 37.2 patients/month
#          APAC sites: 26.9 patients/month → 26.9 patients/month (unchanged)

total_pace_normal = normal_monthly_pace.sum()      # 88.9 patients/month
total_pace_seasonal = affected_monthly_pace.sum()  # 63.1 patients/month
seasonal_reduction = total_pace_normal - total_pace_seasonal
# Example: 88.9 - 63.1 = 25.8 fewer patients/month during holidays

# STEP 5: Run Monte Carlo Simulation
simulator = TrialSimulator(sites_df, patients_target=590, max_months=120)
timeline, cost, ... = simulator.run_monte_carlo(
    n_simulations=1000,
    seasonality_config=seasonality_config
)
# During simulation:
# - Each month, convert simulation_month to calendar_month: (month - 1) % 12
# - If calendar_month in [11, 0, 1]:
#   - Apply multiplier to EU/NA sites: rates *= 0.6
# - Stochastic Poisson sampling with adjusted rates

# STEP 6: Calculate Cumulative Impact
# Over 24-month trial, winter occurs twice (6 affected months total)
trial_months = 24
occurrences_per_year = 1
total_affected_months = len(affected_months) * trial_months / 12
# Example: 3 months × 2 = 6 months of reduced enrollment

patients_lost = seasonal_reduction * total_affected_months
# Example: 25.8 patients/month × 6 months = ~155 patients delayed

recovery_months = patients_lost / total_pace_normal
# Example: 155 / 88.9 = 1.74 additional months needed

# STEP 7: Analyze Variability
p25_timeline = np.percentile(timeline, 25)
p75_timeline = np.percentile(timeline, 75)
iqr = p75_timeline - p25_timeline
# Example: 28 - 23 = 5 months IQR (wider than baseline IQR of 3 months)
# Higher variability due to trial start month sensitivity
```

**Expected Impact**:
- Periodic enrollment slowdowns during affected months
- Impact depends on trial start date and regional distribution
- Strategies with Asia-Pacific diversity are less affected
- Typical impact: +1-3 months, more variable timelines (wider percentile ranges)

---

## Phase 3: Simulation Engine

### 3.1 Monte Carlo Loop

The Monte Carlo engine runs 1000 independent simulations with unique random seeds:

![Monte Carlo Loop](../docs/images/monte-carlo-loop.png)

**Loop Mechanics:**
- Each iteration gets a unique seed from the base RNG for reproducibility
- Successful simulations (those that meet target) contribute to statistics
- Failed simulations (budget exceeded, timeout) are excluded
- Final statistics calculated from successful run distributions

**Implementation** (`simulator.py` lines 300-344):

```python
def run_monte_carlo(n_simulations=1000, **kwargs):
    results_timeline = []
    results_cost = []
    # ... other metrics
    
    base_seed = kwargs.get('random_seed')
    rng = np.random.default_rng(base_seed)
    
    for i in range(n_simulations):
        # Unique seed for each simulation
        sim_seed = rng.integers(2**32 - 1)
        
        time, cost, ... = run_single_simulation(random_seed=sim_seed, **kwargs)
        
        if time is not None:  # Success
            results_timeline.append(time)
            results_cost.append(cost)
    
    return results_timeline, results_cost, ...
```

### 3.2 Single Simulation Loop

Each simulation progresses month-by-month with stochastic processes:

![Single Simulation Loop](../docs/images/single-simulation-loop.png)

**Month-by-Month Execution:**
1. **Initialize**: Set month=0, patients=0, cost=0
2. **Dropout Check**: Bernoulli trial for each active site (monthly risk)
3. **Get Active Sites**: Filter by is_active and activation_month
4. **Calculate Enrollment**: Poisson sampling from monthly pace
5. **Accumulate**: Add patients and cost to totals
6. **Budget Check**: Terminate if cost exceeds cap
7. **Loop**: Continue until target met or max months reached
8. **Return**: Success (metrics) or failure (None)

**Implementation** (`simulator.py` lines 58-140):

```python
def run_single_simulation(activation_delay_months, budget_cap, ...):
    rng = np.random.default_rng(random_seed)
    total_patients = 0
    total_cost = 0
    month = 0
    
    active_sites = sites_df.copy()
    active_sites['is_active'] = True
    
    # Set activation delays
    if activation_delay_months:
        for country, delay in activation_delay_months.items():
            active_sites.loc[sites['country'] == country, 'activation_month'] = delay
    
    while total_patients < target and month < max_months:
        month += 1
        
        # Step 1: Dropout check (stochastic)
        _process_site_dropouts(active_sites, rng)
        
        # Step 2: Get active sites
        currently_active = active_sites[
            (active_sites['is_active']) & 
            (active_sites['activation_month'] < month)
        ]
        
        # Step 3: Enrollment (stochastic)
        patients, cost = _calculate_monthly_enrollment(
            currently_active, month, rng
        )
        
        # Step 4: Accumulate
        total_patients += patients
        total_cost += cost
        
        # Step 5: Budget check
        if budget_cap and total_cost > budget_cap:
            return None, None, None, None, None, None
    
    if total_patients >= target:
        return month, total_cost, diversity, quality_risk, total_patients
    else:
        return None, None, None, None, None, None
```

---

## Phase 4: Statistics Aggregation

### 4.1 Statistical Calculations

```python
# From 1000 simulations, calculate:
median_timeline = np.median(timeline_results)     # Central tendency
p25_timeline = np.percentile(timeline_results, 25) # Best case
p75_timeline = np.percentile(timeline_results, 75) # Worst case
p90_timeline = np.percentile(timeline_results, 90) # 90% confidence

success_rate = len(successful_runs) / 1000 * 100  # Success %
```

### 4.2 Impact Analysis

```python
# Compare scenario vs baseline
timeline_impact = scenario_median - baseline_median
cost_impact = scenario_cost - baseline_cost
diversity_impact = scenario_diversity - baseline_diversity
```

### 4.3 Output Format

```json
{
  "scenario_name": "Site Dropout (3 sites)",
  "success_rate": 95.2,
  "median_timeline": 26.5,
  "p25_timeline": 24.0,
  "p75_timeline": 29.0,
  "p90_timeline": 31.0,
  "timeline_impact": +2.5,
  "median_cost": 29500000,
  "cost_impact": +1200000
}
```

---

## Key Algorithms

### Algorithm 1: Site Dropout Processing

**Problem**: Determine which sites drop out each month

**Solution**: Vectorized Bernoulli trials

```python
def _process_site_dropouts(active_sites, rng):
    # Convert annual → monthly risk
    # P(monthly) = 1 - (1 - P(annual))^(1/12)
    monthly_risks = 1 - (1 - annual_risks) ** (1/12)
    
    # Vectorized random sampling
    dropout_rolls = rng.random(size=len(sites))
    
    # Bernoulli trial
    dropped = dropout_rolls < monthly_risks
    
    # Deactivate sites
    active_sites.loc[dropped_indices, 'is_active'] = False
```

**Complexity**: O(n) where n = number of active sites

### Algorithm 2: Monthly Enrollment Calculation

**Problem**: Calculate patient enrollment for each site

**Solution**: Poisson sampling from monthly pace

```python
def _calculate_monthly_enrollment(sites, month, rng):
    # Calculate monthly pace
    monthly_pace = (capacity * enrollment_rate) / duration
    # Example: (100 * 0.8) / 18 = 4.44 patients/month
    
    # Apply seasonality
    if month % 12 in affected_months:
        monthly_pace[region_mask] *= multiplier
    
    # Poisson sampling (stochastic)
    enrolled_per_site = rng.poisson(lam=monthly_pace)
    
    # Aggregate
    total_patients = np.sum(enrolled_per_site)
    total_cost = np.sum(enrolled_per_site * cost_per_patient)
    
    return total_patients, total_cost
```

**Why Poisson?**
- Models count events in fixed intervals
- Appropriate for patient arrivals (rare events)
- Mean = Variance = λ (monthly pace)

**Complexity**: O(n) where n = number of active sites

### Algorithm 3: Diversity Index

**Problem**: Measure geographic spread

**Solution**: Normalized country-region product

```python
def _calculate_diversity(sites):
    num_sites = len(sites)
    regions = len(set(sites['region']))
    countries = len(set(sites['country']))
    
    # Formula: √(regions × countries) / num_sites
    diversity = np.sqrt(regions * countries) / num_sites
    return diversity
```

**Range**: [0, ∞), higher is better

**Complexity**: O(n) where n = number of sites

### Algorithm 4: Quality Risk Calculation

**Problem**: Assess overall quality risk from active sites

**Solution**: Average deviation rate converted to percentile

```python
def _calculate_quality_risk(sites):
    if sites.empty:
        return 100.0  # Maximum risk if no sites
    
    # Average deviation rate across all sites
    total_risk = sites['deviation_rate'].sum()
    avg_risk = total_risk / len(sites)
    
    # Convert to percentile (0-100 scale)
    return avg_risk * 100
```

**Range**: [0, 100], lower is better

**Complexity**: O(n) where n = number of sites

### Algorithm 5: Annual to Monthly Risk Conversion

**Problem**: Convert annual dropout risk to monthly probability

**Solution**: Compound probability formula

```python
def convert_annual_to_monthly_risk(annual_risk):
    # P(monthly) = 1 - (1 - P(annual))^(1/12)
    # Example: 5% annual risk → 0.427% monthly risk
    monthly_risk = 1 - (1 - annual_risk) ** (1/12)
    return monthly_risk
```

**Why this formula?**
- Assumes independent monthly events
- Preserves probability over 12 months
- Example: `1 - (1 - 0.05)^(1/12) = 0.00427`

**Complexity**: O(1)

### Algorithm 6: Seasonality Application

**Problem**: Adjust enrollment rates for seasonal variations

**Solution**: Region-based multiplier for specific months

```python
def _apply_seasonality(rates, sites, month, seasonality_config):
    # Convert simulation month to calendar month (0-11)
    current_month_of_year = (month - 1) % 12
    
    # Check if current month is affected
    if current_month_of_year in seasonality_config['months']:
        # Create mask for affected regions
        region_mask = sites['region'].isin(seasonality_config['regions'])
        
        # Apply multiplier to affected sites
        rates = rates.copy()
        rates[region_mask] *= seasonality_config['multiplier']
    
    return rates
```

**Example**:
- Months: [11, 0, 1] (Dec, Jan, Feb)
- Regions: ['Europe', 'North America']
- Multiplier: 0.6 (40% reduction)

**Complexity**: O(n) where n = number of sites

---

## Randomness & Determinism

### What's Precalculated (Deterministic)

1. **Site selection** for dropout scenarios
2. **Enrollment rate reductions** for underperformance
3. **Budget caps** from percentage cuts
4. **Activation delays** by country
5. **Disruption windows** (which months)
6. **Monthly pace formula**: `(capacity × rate) / duration`

### What's Stochastic (Random)

1. **Patient enrollment**: Poisson sampling each month
2. **Site dropouts**: Bernoulli trial each month per site
3. **Simulation order**: Independent random seeds

### Reproducibility

```python
# Setting base seed ensures reproducibility
runner.run_monte_carlo(n_simulations=1000, random_seed=42)

# Generates sequence: seed₁, seed₂, ..., seed₁₀₀₀
# Each simulation uses unique seed but sequence is reproducible
```

---

## Complete Example

### Request Flow

```
POST /api/mc-simulation/simulate
{
  "strategy_id": 123,
  "run_id": 45,
  "n_simulations": 1000
}
```

### Processing Steps

1. **Fetch**: `get_optimization_run_details(45)` → strategy with 30 sites
2. **Convert**: Normalize enrollment rates, calculate defaults → DataFrame
3. **Validate**: Check ranges and required columns
4. **Baseline**: Run 1000 simulations → median 24 months, $28M
5. **Scenario**: Site dropout (3 sites) → Run 1000 simulations
6. **Compare**: Scenario median 26.5 months → Impact +2.5 months
7. **Response**: Return JSON with statistics and charts

### Response Format

```json
{
  "success": true,
  "strategy_name": "Balanced_Strategy",
  "baseline": {
    "median_timeline": 24.0,
    "median_cost": 28000000,
    "success_rate": 98.5,
    "p90_timeline": 27.0
  },
  "scenario_results": [{
    "scenario_name": "Site Dropout (3 sites)",
    "median_timeline": 26.5,
    "timeline_impact": 2.5,
    "median_cost": 29200000,
    "cost_impact": 1200000,
    "success_rate": 95.2
  }]
}
```

---

## Module Reference

| Module | Purpose | Key Functions |
|--------|---------|---------------|
| `simulator.py` | Core simulation engine | `TrialSimulator.run_monte_carlo()`, `run_single_simulation()` |
| `scenarios.py` | Scenario definitions | `ScenarioRunner.run_baseline()`, `run_site_dropout()` |
| `data_converter.py` | DB → Simulation format | `convert_strategy_sites_to_simulation_format()` |
| `api.py` | API endpoints | `run_baseline_simulation()`, `run_batch_scenarios()` |
| `utils.py` | Visualization & stats | `plot_results()`, `calculate_statistics()` |

---

## Summary

The MC Simulation system transforms optimization strategies into probabilistic models through:

1. **Data Preparation**: Normalize and validate site parameters
2. **Scenario Configuration**: Precalculate modifications (dropouts, budget caps)
3. **Monte Carlo Execution**: Run 1000 independent month-by-month simulations
4. **Statistical Analysis**: Aggregate results into medians, percentiles, and impacts

**Key Innovation**: Separates deterministic scenario setup from stochastic simulation, enabling efficient comparison of multiple scenarios against a single baseline.
