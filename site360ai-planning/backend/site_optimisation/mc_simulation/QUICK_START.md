# Quick Start Guide - MC Simulation for Optimization Strategies

## 🚀 Run CLI (Fastest Way to Get Started)

```bash
cd backend
python -m site_optimisation.mc_simulation.cli
```

Follow the prompts:
1. Enter optimization run ID (e.g., `50`)
2. Enter strategy ID (e.g., `102`)
3. View results
4. Optionally run scenarios

## 📊 Python Script

```python
from backend.db.optimization import get_optimization_run_details
from site_optimisation.mc_simulation.data_converter import prepare_strategy_for_simulation
from site_optimisation.mc_simulation import ScenarioRunner

# 1. Get the data
run_id = 50
strategy_id = 102

run_details = get_optimization_run_details(run_id)
strategy = next(s for s in run_details['strategies'] if s['id'] == strategy_id)

# 2. Prepare for simulation
sites_df, params = prepare_strategy_for_simulation(strategy, run_details['constraints'])

# 3. Run simulation
runner = ScenarioRunner(sites_df, params['patients_target'], n_simulations=1000)
baseline = runner.run_baseline()

# 4. Print results
print(f"Timeline: {baseline.median_timeline:.1f} months")
print(f"Cost: ${baseline.median_cost/1e6:.2f}M")

# 5. Run scenario
dropout = runner.run_site_dropout(n_sites_dropped=3)
print(f"Impact: {dropout.timeline_impact:+.1f} months")
```

## 🌐 API Usage

### 1. List Runs
```bash
curl http://localhost:8000/api/mc-simulation/runs
```

### 2. Get Strategies
```bash
curl http://localhost:8000/api/mc-simulation/runs/50/strategies
```

### 3. Run Simulation
```bash
curl -X POST http://localhost:8000/api/mc-simulation/simulate/baseline \
  -H "Content-Type: application/json" \
  -d '{
    "strategy_id": 102,
    "run_id": 50,
    "n_simulations": 1000
  }'
```

### 4. Run Scenario
```bash
curl -X POST "http://localhost:8000/api/mc-simulation/simulate/scenario?strategy_id=102&run_id=50" \
  -H "Content-Type: application/json" \
  -d '{
    "scenario_type": "site_dropout",
    "parameters": {"n_sites": 3}
  }'
```

## 📁 File Structure

```
mc_simulation/
├── __init__.py              # Main exports
├── simulator.py             # Core MC engine
├── scenarios.py             # Scenario runner
├── data_converter.py        # Strategy → Simulation converter
├── cli.py                   # Interactive CLI
├── api.py                   # API logic
├── routes.py                # FastAPI routes
├── utils.py                 # Plotting & reporting
└── OPTIMIZATION_STRATEGY_GUIDE.md  # Detailed guide
```

## 🔧 Available Scenarios

| Scenario | Parameters | Example |
|----------|-----------|---------|
| Site Dropout | `n_sites` | `{"n_sites": 3}` |
| Underperformance | `n_sites`, `reduction` | `{"n_sites": 5, "reduction": 0.4}` |
| Regulatory Delay | `country`, `delay_months` | `{"country": "USA", "delay_months": 2}` |
| Budget Cut | `cut_percent` | `{"cut_percent": 0.2}` |
| Increased Dropout | `increase` | `{"increase": 0.15}` |
| Supply Disruption | `start_month`, `duration` | `{"start_month": 6, "duration": 3}` |
| Seasonal Variation | `months`, `regions`, `multiplier` | `{"months": [11], "regions": ["Europe"], "multiplier": 0.5}` |

## 🎯 Common Use Cases

### Compare Multiple Strategies
```python
for strategy in run_details['strategies']:
    sites_df, params = prepare_strategy_for_simulation(strategy, run_details['constraints'])
    runner = ScenarioRunner(sites_df, params['patients_target'])
    baseline = runner.run_baseline()
    print(f"{strategy['strategy_name']}: {baseline.median_timeline:.1f} months")
```

### Risk Analysis
```python
baseline = runner.run_baseline()
dropout_2 = runner.run_site_dropout(2)
dropout_5 = runner.run_site_dropout(5)

print(f"Baseline: {baseline.median_timeline:.1f} months")
print(f"If 2 sites drop: {dropout_2.median_timeline:.1f} months (+{dropout_2.timeline_impact:.1f})")
print(f"If 5 sites drop: {dropout_5.median_timeline:.1f} months (+{dropout_5.timeline_impact:.1f})")
```

### What-If Analysis
```python
# What if we lose sites in Europe?
europe_sites = sites_df[sites_df['region'] == 'Europe']
non_europe_df = sites_df[sites_df['region'] != 'Europe']

runner_without_europe = ScenarioRunner(non_europe_df, 600)
result = runner_without_europe.run_baseline()
print(f"Without Europe: {result.median_timeline:.1f} months")
```

## ⚠️ Important Notes

1. **Database Required**: Ensure PostgreSQL is running and accessible
2. **Data Quality**: Sites need `historical_performance` and `risk_profile` data
3. **Simulation Count**: Higher = more accurate but slower (1000 is good default)
4. **Success Rate**: <90% may indicate infeasible targets

## 📚 Full Documentation

- **OPTIMIZATION_STRATEGY_GUIDE.md** - Complete API & CLI reference
- **INTEGRATION_GUIDE.md** - How to integrate with your system
- **README.md** - Module overview and examples
- **MODULE_SUMMARY.md** - Architecture and implementation details

## 🐛 Troubleshooting

**Error: "No valid sites found"**
→ Check that sites have required fields in database

**Error: "enrollment_rate must be between 0 and 1"**
→ Data converter handles this automatically; check source data

**CLI hangs**
→ Verify database connection in `config.py`

## 💡 Tips

- Start with CLI to understand the workflow
- Use API for automation and integration
- Cache results to avoid re-running expensive simulations
- Run baseline first, then scenarios
- Compare baseline success_rate - should be >90%
