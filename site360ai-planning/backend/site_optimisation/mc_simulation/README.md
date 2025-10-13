# Monte Carlo Simulation Module

A comprehensive Monte Carlo simulation system for modeling clinical trial scenarios with various risk factors and constraints.

## Overview

This module provides tools to simulate and analyze clinical trial outcomes under different scenarios including:

- Site dropouts and underperformance
- Regulatory delays
- Budget constraints
- Supply chain disruptions
- Seasonal variations
- Geographic capacity shifts

## Installation

The module requires the following dependencies:

```bash
pip install numpy pandas matplotlib
```

## Components

### 1. TrialSimulator

Core simulation engine that models individual trial simulations with configurable parameters.

**Features:**
- Site activation tracking with delays
- Monthly patient enrollment using binomial distributions
- Site dropout modeling based on risk profiles
- Budget constraints
- Supply disruption handling
- Seasonal enrollment variations

### 2. ScenarioRunner

High-level interface for running and comparing multiple scenarios against a baseline.

**Available Scenarios:**
- `run_baseline()` - Establish baseline metrics
- `run_site_dropout()` - Model unexpected site dropouts
- `run_site_underperformance()` - Model sites performing below expectations
- `run_timeline_acceleration()` - Calculate probability of meeting accelerated timelines
- `run_geographic_shift()` - Model capacity shifts between regions
- `run_regulatory_delay()` - Model country-specific activation delays
- `run_budget_cut()` - Model budget constraints
- `run_increased_dropout()` - Model increased dropout rates
- `run_supply_disruption()` - Model supply chain interruptions
- `run_seasonal_variation()` - Model seasonal enrollment patterns

### 3. Utilities

Helper functions for visualization, analysis, and reporting:
- `plot_results()` - Generate histograms of simulation results
- `plot_comparison()` - Compare multiple scenarios
- `calculate_statistics()` - Compute summary statistics
- `generate_summary_report()` - Create text-based reports
- `save_results_to_json()` - Export results to JSON

## Usage Examples

### Basic Usage

```python
from site_optimisation.mc_simulation import ScenarioRunner, prepare_sites_dataframe

# Prepare sites data
sites_df = prepare_sites_dataframe(sites_data)

# Initialize scenario runner
runner = ScenarioRunner(
    sites_df=sites_df,
    patients_target=600,
    n_simulations=1000
)

# Run baseline
baseline = runner.run_baseline()
print(f"Baseline Median Timeline: {baseline.median_timeline:.1f} months")
print(f"Baseline Median Cost: ${baseline.median_cost/1e6:.2f}M")
```

### Running Scenarios

```python
# Site dropout scenario
dropout_result = runner.run_site_dropout(n_sites_dropped=3)
print(f"Timeline Impact: {dropout_result.timeline_impact:+.1f} months")

# Underperformance scenario
underperform_result = runner.run_site_underperformance(
    n_sites=5,
    performance_reduction=0.4  # 40% drop
)

# Regulatory delay scenario
delay_result = runner.run_regulatory_delay(
    country='United States',
    delay_months=2
)

# Budget constraint scenario
budget_result = runner.run_budget_cut(budget_cut_percent=0.2)
print(f"Success Rate: {budget_result['success_rate']:.1f}%")
```

### Advanced Scenarios

```python
# Geographic capacity shift
geo_result = runner.run_geographic_shift(
    from_region='Europe',
    to_region='North America',
    capacity_shift_percent=0.3
)

# Supply disruption
supply_result = runner.run_supply_disruption(
    disruption_start_month=6,
    disruption_duration_months=3
)

# Seasonal variation
seasonal_result = runner.run_seasonal_variation(
    months=[11],  # December (0-indexed)
    regions=['Europe'],
    multiplier=0.5  # 50% enrollment rate
)
```

### Visualization

```python
from site_optimisation.mc_simulation import plot_results

# Plot single scenario
plot_results(
    baseline.timeline_results,
    title="Baseline Timeline Distribution",
    xlabel="Months to Completion",
    save_path="baseline_timeline.png"
)

# Plot with baseline comparison
plot_results(
    dropout_result.timeline_results,
    title="Site Dropout Timeline",
    xlabel="Months to Completion",
    baseline_median=baseline.median_timeline,
    save_path="dropout_timeline.png"
)
```

### Reporting

```python
from site_optimisation.mc_simulation import generate_summary_report

# Generate summary report
results_list = [
    {
        'scenario_name': baseline.scenario_name,
        'median_timeline': baseline.median_timeline,
        'median_cost': baseline.median_cost,
        'success_rate': baseline.success_rate
    },
    {
        'scenario_name': dropout_result.scenario_name,
        'median_timeline': dropout_result.median_timeline,
        'median_cost': dropout_result.median_cost,
        'timeline_impact': dropout_result.timeline_impact,
        'cost_impact': dropout_result.cost_impact,
        'success_rate': dropout_result.success_rate
    }
]

report = generate_summary_report(results_list)
print(report)
```

## Data Requirements

The sites DataFrame must contain the following columns:

- `id`: Unique site identifier
- `name`: Site name
- `country`: Country name
- `region`: Geographic region
- `enrollment_capacity`: Maximum patients per month
- `enrollment_rate`: Historical enrollment success rate (0-1)
- `cost_per_patient`: Cost per enrolled patient
- `dropout_risk`: Annual site dropout probability (0-1)

### Example Data Preparation

```python
# From JSON data
import json

with open('sites_data.json', 'r') as f:
    data = json.load(f)

sites_df = prepare_sites_dataframe(data['sites'])
```

## Output Metrics

### SimulationResult Object

Each scenario returns a `SimulationResult` object with:

- `scenario_name`: Descriptive name
- `timeline_results`: List of completion times (months)
- `cost_results`: List of total costs
- `median_timeline`: Median completion time
- `median_cost`: Median total cost
- `success_rate`: Percentage of successful simulations
- `timeline_impact`: Change vs baseline (if applicable)
- `cost_impact`: Change vs baseline (if applicable)
- Percentiles: `p25_timeline`, `p75_timeline`, `p25_cost`, `p75_cost`

## Performance Considerations

- **Simulation Count**: 1000 simulations provides good balance of accuracy and speed
- **Max Months**: Default 120 months (10 years) prevents infinite loops
- **Large Datasets**: For 50+ sites, consider parallel processing

## Integration with Existing System

The module is designed to integrate with the existing site optimization system:

```python
from site_optimisation.mc_simulation import ScenarioRunner
from site_optimisation.models import Site  # Your existing models

# Convert your site models to DataFrame
sites_data = [site.to_dict() for site in Site.query.all()]
sites_df = prepare_sites_dataframe(sites_data)

# Run simulations
runner = ScenarioRunner(sites_df, patients_target=600)
results = runner.run_baseline()
```

## Future Enhancements

Potential additions:
- Parallel simulation execution
- More sophisticated enrollment models
- Patient-level demographics modeling
- Cost breakdown by category
- Interactive visualization dashboard
- API endpoints for web integration

## License

Internal use for Site360 AI Planning system.
