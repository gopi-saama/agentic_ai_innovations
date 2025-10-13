# Monte Carlo Simulation for Optimization Strategies - Usage Guide

This guide explains how to run Monte Carlo simulations on optimization strategies using both the CLI and API interfaces.

## Overview

The module now supports running MC simulations on optimization strategies stored in the database. The workflow is:

1. User selects an **optimization run** by ID
2. System fetches all **strategies** for that run
3. User selects a specific **strategy**
4. System runs MC simulation on the selected strategy's sites

## Installation

Ensure you have the required dependencies:

```bash
pip install numpy pandas matplotlib psycopg2-binary fastapi pydantic
```

## Using the CLI (Interactive Mode)

### Starting the CLI

From the backend directory:

```bash
python -m site_optimisation.mc_simulation.cli
```

### Workflow

#### Step 1: View and Select Optimization Run

The CLI will display all available optimization runs:

```
================================================================================
                     SELECT OPTIMIZATION RUN                                   
================================================================================

Fetching optimization runs...
ID       Session ID           Date                 Description                   
--------------------------------------------------------------------------------
50       opt-2024-03-15       2024-03-15 14:30    Trial Phase III Strategy    
49       opt-2024-03-14       2024-03-14 10:15    Oncology Study Optimization  
48       opt-2024-03-13       2024-03-13 16:45    No description               

Enter optimization run ID (or 'q' to quit): 50
```

#### Step 2: View and Select Strategy

After selecting a run, available strategies are displayed:

```
================================================================================
                          SELECT STRATEGY                                      
================================================================================

Optimization Run: opt-2024-03-15

ID       Strategy Name             Sites    Timeline     Cost/Pt      
--------------------------------------------------------------------------------
101      Cost-Optimized            15       24.5         $4,200       
102      Timeline-Optimized        18       18.2         $5,800       
103      Balanced                  16       21.3         $4,900       

Enter strategy ID (or 'q' to quit): 102
```

#### Step 3: Run Simulation

The system runs the simulation and displays results:

```
================================================================================
              RUNNING MONTE CARLO SIMULATION                                   
================================================================================

Strategy: Timeline-Optimized
Number of sites: 18

Preparing data for simulation...
Target enrollment: 600 patients
Running 1000 simulations...

--------------------------------------------------------------------------------
                         BASELINE RESULTS                                      
--------------------------------------------------------------------------------
Median Timeline: 18.3 months
Median Cost: $3.48M
Success Rate: 98.5%

Timeline Range (P25-P75): 16.2 - 20.8 months
Cost Range (P25-P75): $3.12M - $3.89M

================================================================================
Run additional scenarios? (y/n): y
```

#### Step 4: Run Additional Scenarios (Optional)

If you choose to run scenarios:

```
Available Scenarios:
1. Site Dropout (specify number of sites)
2. Site Underperformance (specify number and percentage)
3. Regulatory Delay (specify country and months)
4. Budget Cut (specify percentage)
5. Increased Dropout Rate (specify percentage)
6. Supply Disruption (specify start month and duration)
7. Done (return to main menu)

Select scenario (1-7): 1
Number of sites to drop: 2

--------------------------------------------------------------------------------
Scenario: Site Dropout (2 sites)
Median Timeline: 20.1 months
  Impact: +1.8 months
Median Cost: $3.62M
  Impact: +$0.14M
Success Rate: 97.2%
```

## Using the API

### Registering Routes

Add the MC simulation routes to your FastAPI app:

```python
from fastapi import FastAPI
from site_optimisation.mc_simulation.routes import router as mc_sim_router

app = FastAPI()

# Register MC simulation routes
app.include_router(mc_sim_router)
```

### API Endpoints

#### 1. List All Optimization Runs

```http
GET /api/mc-simulation/runs
```

**Response:**
```json
{
  "success": true,
  "runs": [
    {
      "id": 50,
      "session_id": "opt-2024-03-15",
      "run_date": "2024-03-15T14:30:00",
      "description": "Trial Phase III Strategy",
      "n_strategies": 3
    }
  ],
  "count": 1
}
```

**Python Example:**
```python
import requests

response = requests.get("http://localhost:8000/api/mc-simulation/runs")
runs = response.json()['runs']

for run in runs:
    print(f"Run {run['id']}: {run['session_id']}")
```

#### 2. Get Strategies for a Run

```http
GET /api/mc-simulation/runs/{run_id}/strategies
```

**Response:**
```json
{
  "success": true,
  "run_id": 50,
  "session_id": "opt-2024-03-15",
  "strategies": [
    {
      "id": 102,
      "strategy_name": "Timeline-Optimized",
      "n_sites": 18,
      "metrics": {
        "projected_lpi": 18.2,
        "cost_per_patient": 5800,
        "diversity_index": 0.72,
        "risk_profile": 0.15
      },
      "weights": {
        "timeline": 2.0,
        "cost": 0.5,
        "quality": 1.0,
        "diversity": 1.0
      }
    }
  ],
  "count": 1
}
```

**Python Example:**
```python
run_id = 50
response = requests.get(f"http://localhost:8000/api/mc-simulation/runs/{run_id}/strategies")
strategies = response.json()['strategies']

for strategy in strategies:
    print(f"Strategy {strategy['id']}: {strategy['strategy_name']} ({strategy['n_sites']} sites)")
```

#### 3. Run Baseline Simulation

```http
POST /api/mc-simulation/simulate/baseline
```

**Request Body:**
```json
{
  "strategy_id": 102,
  "run_id": 50,
  "n_simulations": 1000,
  "max_months": 120
}
```

**Response:**
```json
{
  "success": true,
  "strategy_name": "Timeline-Optimized",
  "baseline": {
    "scenario_name": "Baseline",
    "median_timeline": 18.3,
    "median_cost": 3480000,
    "p25_timeline": 16.2,
    "p75_timeline": 20.8,
    "p25_cost": 3120000,
    "p75_cost": 3890000,
    "success_rate": 98.5,
    "timeline_impact": null,
    "cost_impact": null,
    "statistics": {
      "timeline": {
        "count": 985,
        "mean": 18.5,
        "median": 18.3,
        "std": 2.1,
        "min": 14.0,
        "max": 26.0
      },
      "cost": {...}
    }
  },
  "simulation_params": {
    "patients_target": 600,
    "n_simulations": 1000,
    "max_months": 120,
    "strategy_name": "Timeline-Optimized"
  },
  "message": "Simulation completed successfully"
}
```

**Python Example:**
```python
request_data = {
    "strategy_id": 102,
    "run_id": 50,
    "n_simulations": 1000,
    "max_months": 120
}

response = requests.post(
    "http://localhost:8000/api/mc-simulation/simulate/baseline",
    json=request_data
)

result = response.json()
if result['success']:
    baseline = result['baseline']
    print(f"Median Timeline: {baseline['median_timeline']:.1f} months")
    print(f"Median Cost: ${baseline['median_cost']/1e6:.2f}M")
```

#### 4. Run Specific Scenario

```http
POST /api/mc-simulation/simulate/scenario?strategy_id=102&run_id=50&n_simulations=1000
```

**Request Body:**
```json
{
  "scenario_type": "site_dropout",
  "parameters": {
    "n_sites": 2
  }
}
```

**Other Scenario Types:**

**Site Underperformance:**
```json
{
  "scenario_type": "underperformance",
  "parameters": {
    "n_sites": 5,
    "reduction": 0.4
  }
}
```

**Regulatory Delay:**
```json
{
  "scenario_type": "regulatory_delay",
  "parameters": {
    "country": "United States",
    "delay_months": 3
  }
}
```

**Budget Cut:**
```json
{
  "scenario_type": "budget_cut",
  "parameters": {
    "cut_percent": 0.2
  }
}
```

**Increased Dropout:**
```json
{
  "scenario_type": "increased_dropout",
  "parameters": {
    "increase": 0.15
  }
}
```

**Supply Disruption:**
```json
{
  "scenario_type": "supply_disruption",
  "parameters": {
    "start_month": 6,
    "duration": 3
  }
}
```

**Seasonal Variation:**
```json
{
  "scenario_type": "seasonal_variation",
  "parameters": {
    "months": [11],
    "regions": ["Europe"],
    "multiplier": 0.5
  }
}
```

**Python Example:**
```python
params = {
    "strategy_id": 102,
    "run_id": 50,
    "n_simulations": 1000
}

scenario = {
    "scenario_type": "site_dropout",
    "parameters": {
        "n_sites": 2
    }
}

response = requests.post(
    "http://localhost:8000/api/mc-simulation/simulate/scenario",
    params=params,
    json=scenario
)

result = response.json()
if result['success']:
    scenario_result = result['scenario']
    print(f"Timeline Impact: {scenario_result['timeline_impact']:+.1f} months")
```

#### 5. Run Multiple Scenarios (Batch)

```http
POST /api/mc-simulation/simulate/batch
```

**Request Body:**
```json
{
  "strategy_id": 102,
  "run_id": 50,
  "n_simulations": 1000,
  "scenarios": [
    {
      "scenario_type": "site_dropout",
      "parameters": {"n_sites": 2}
    },
    {
      "scenario_type": "regulatory_delay",
      "parameters": {"country": "United States", "delay_months": 2}
    },
    {
      "scenario_type": "budget_cut",
      "parameters": {"cut_percent": 0.2}
    }
  ]
}
```

**Python Example:**
```python
batch_request = {
    "strategy_id": 102,
    "run_id": 50,
    "n_simulations": 1000,
    "scenarios": [
        {"scenario_type": "site_dropout", "parameters": {"n_sites": 2}},
        {"scenario_type": "regulatory_delay", "parameters": {"country": "United States", "delay_months": 2}},
        {"scenario_type": "budget_cut", "parameters": {"cut_percent": 0.2}}
    ]
}

response = requests.post(
    "http://localhost:8000/api/mc-simulation/simulate/batch",
    json=batch_request
)

result = response.json()
if result['success']:
    print(f"Baseline: {result['baseline']['median_timeline']:.1f} months")
    for scenario in result['scenario_results']:
        print(f"{scenario['scenario_name']}: {scenario['timeline_impact']:+.1f} months impact")
```

## Direct Python Usage

You can also use the module directly in Python:

```python
from backend.db.optimization import get_optimization_run_details
from site_optimisation.mc_simulation.data_converter import prepare_strategy_for_simulation
from site_optimisation.mc_simulation import ScenarioRunner

# Fetch run and strategy
run_details = get_optimization_run_details(run_id=50)
strategy = run_details['strategies'][0]  # Select first strategy

# Prepare for simulation
sites_df, sim_params = prepare_strategy_for_simulation(
    strategy,
    run_details['constraints']
)

# Run simulation
runner = ScenarioRunner(
    sites_df=sites_df,
    patients_target=sim_params['patients_target'],
    n_simulations=1000
)

# Run baseline
baseline = runner.run_baseline()
print(f"Median Timeline: {baseline.median_timeline:.1f} months")

# Run scenarios
dropout = runner.run_site_dropout(n_sites_dropped=3)
print(f"Dropout Impact: {dropout.timeline_impact:+.1f} months")
```

## Data Flow

```
Optimization Run (DB)
  └── Strategies
      └── Selected Strategy
          └── Sites (with historical_performance, risk_profile)
              └── Converted to MC Simulation Format
                  ├── enrollment_rate (probability 0-1)
                  ├── enrollment_capacity (patients/month)
                  ├── cost_per_patient ($)
                  └── dropout_risk (annual probability)
                      └── Monte Carlo Simulation
                          ├── Baseline Results
                          └── Scenario Results
```

## Troubleshooting

### Issue: "No valid sites found after conversion"

**Cause:** Site data is missing required fields (enrollment_rate, cost_per_patient, dropout_risk)

**Solution:** Ensure all sites have `historical_performance` and `risk_profile` data in the database.

### Issue: "enrollment_rate must be between 0 and 1"

**Cause:** The converter automatically handles both probability (0-1) and patients/month (>1) formats.

**Solution:** If this error occurs, check the `historical_performance.enrollment_rate` values in your database.

### Issue: CLI hangs when fetching runs

**Cause:** Database connection issues

**Solution:** Verify database connection settings in `backend/site_optimisation/config.py`

## Best Practices

1. **Run Simulations in Background**: For production, use Celery tasks for long-running simulations
2. **Cache Results**: Store simulation results in database to avoid re-computation
3. **Batch Processing**: Use the batch endpoint to run multiple scenarios efficiently
4. **Error Handling**: Always check the `success` field in API responses
5. **Logging**: Enable detailed logging for troubleshooting

## Next Steps

- Implement result caching in database
- Add progress tracking for long-running simulations
- Create visualization dashboard for results
- Add export functionality (PDF reports, Excel)
- Integrate with optimization workflow
