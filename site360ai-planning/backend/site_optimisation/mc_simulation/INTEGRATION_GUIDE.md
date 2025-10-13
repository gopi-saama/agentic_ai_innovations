# Monte Carlo Simulation - Integration Guide

This guide explains how to integrate the Monte Carlo simulation module with the existing Site360 AI Planning system.

## Quick Start

### 1. Import the Module

```python
from site_optimisation.mc_simulation import (
    ScenarioRunner,
    prepare_sites_dataframe,
    plot_results,
    generate_summary_report
)
```

### 2. Basic Integration with Existing Models

```python
from site_optimisation.models import Site
from site_optimisation.mc_simulation import ScenarioRunner, prepare_sites_dataframe

def run_simulation_for_trial(trial_id: int):
    """Run Monte Carlo simulation for a specific trial."""
    
    # Get sites from database
    sites = Site.query.filter_by(trial_id=trial_id).all()
    
    # Convert to format expected by simulation
    sites_data = [
        {
            'id': site.id,
            'name': site.name,
            'country': site.country,
            'region': site.region,
            'enrollment_capacity': site.enrollment_capacity,
            'historical_performance': {
                'enrollment_rate': site.enrollment_rate,
                'cost_per_patient': site.cost_per_patient
            },
            'risk_profile': {
                'dropout_risk': site.dropout_risk
            }
        }
        for site in sites
    ]
    
    # Prepare DataFrame
    sites_df = prepare_sites_dataframe(sites_data)
    
    # Initialize runner
    runner = ScenarioRunner(
        sites_df=sites_df,
        patients_target=600,  # Get from trial config
        n_simulations=1000
    )
    
    # Run baseline
    baseline = runner.run_baseline()
    
    return {
        'median_timeline': baseline.median_timeline,
        'median_cost': baseline.median_cost,
        'p25_timeline': baseline.p25_timeline,
        'p75_timeline': baseline.p75_timeline,
        'success_rate': baseline.success_rate
    }
```

## API Endpoint Examples

### FastAPI Integration

```python
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel
from typing import List, Optional

router = APIRouter(prefix="/api/simulations", tags=["simulations"])

class SimulationRequest(BaseModel):
    trial_id: int
    patients_target: int = 600
    n_simulations: int = 1000

class ScenarioRequest(BaseModel):
    scenario_type: str
    parameters: dict

@router.post("/baseline")
async def run_baseline_simulation(request: SimulationRequest):
    """Run baseline Monte Carlo simulation."""
    try:
        # Get sites data
        sites = get_sites_for_trial(request.trial_id)
        sites_df = prepare_sites_dataframe(sites)
        
        # Run simulation
        runner = ScenarioRunner(
            sites_df=sites_df,
            patients_target=request.patients_target,
            n_simulations=request.n_simulations
        )
        
        baseline = runner.run_baseline()
        
        return {
            'success': True,
            'data': {
                'scenario_name': baseline.scenario_name,
                'median_timeline': baseline.median_timeline,
                'median_cost': baseline.median_cost,
                'p25_timeline': baseline.p25_timeline,
                'p75_timeline': baseline.p75_timeline,
                'p90_timeline': np.percentile(baseline.timeline_results, 90),
                'success_rate': baseline.success_rate,
                'timeline_distribution': {
                    'mean': np.mean(baseline.timeline_results),
                    'std': np.std(baseline.timeline_results)
                }
            }
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@router.post("/scenario")
async def run_scenario_simulation(
    trial_id: int,
    scenario: ScenarioRequest
):
    """Run specific scenario simulation."""
    try:
        # Get sites data
        sites = get_sites_for_trial(trial_id)
        sites_df = prepare_sites_dataframe(sites)
        
        # Initialize runner
        runner = ScenarioRunner(
            sites_df=sites_df,
            patients_target=600,
            n_simulations=1000
        )
        
        # Run baseline first
        baseline = runner.run_baseline()
        
        # Run specific scenario
        result = None
        
        if scenario.scenario_type == "site_dropout":
            result = runner.run_site_dropout(
                n_sites_dropped=scenario.parameters.get('n_sites', 3)
            )
        elif scenario.scenario_type == "underperformance":
            result = runner.run_site_underperformance(
                n_sites=scenario.parameters.get('n_sites', 5),
                performance_reduction=scenario.parameters.get('reduction', 0.4)
            )
        elif scenario.scenario_type == "regulatory_delay":
            result = runner.run_regulatory_delay(
                country=scenario.parameters.get('country'),
                delay_months=scenario.parameters.get('delay_months', 2)
            )
        elif scenario.scenario_type == "budget_cut":
            result = runner.run_budget_cut(
                budget_cut_percent=scenario.parameters.get('cut_percent', 0.2)
            )
            # Budget cut returns a dict, not SimulationResult
            return {'success': True, 'data': result}
        else:
            raise HTTPException(
                status_code=400,
                detail=f"Unknown scenario type: {scenario.scenario_type}"
            )
        
        return {
            'success': True,
            'data': {
                'scenario_name': result.scenario_name,
                'median_timeline': result.median_timeline,
                'median_cost': result.median_cost,
                'timeline_impact': result.timeline_impact,
                'cost_impact': result.cost_impact,
                'success_rate': result.success_rate
            }
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@router.post("/compare")
async def compare_scenarios(
    trial_id: int,
    scenarios: List[ScenarioRequest]
):
    """Compare multiple scenarios."""
    try:
        sites = get_sites_for_trial(trial_id)
        sites_df = prepare_sites_dataframe(sites)
        
        runner = ScenarioRunner(sites_df, patients_target=600)
        baseline = runner.run_baseline()
        
        results = [{
            'scenario_name': 'Baseline',
            'median_timeline': baseline.median_timeline,
            'median_cost': baseline.median_cost,
            'success_rate': baseline.success_rate
        }]
        
        # Run each scenario
        for scenario in scenarios:
            # ... run scenario and append to results
            pass
        
        return {
            'success': True,
            'data': {
                'baseline': results[0],
                'scenarios': results[1:],
                'summary': generate_summary_report(results)
            }
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
```

## Database Integration

### Storing Simulation Results

```python
from sqlalchemy import Column, Integer, Float, String, DateTime, JSON
from datetime import datetime

class SimulationResult(Base):
    __tablename__ = 'simulation_results'
    
    id = Column(Integer, primary_key=True)
    trial_id = Column(Integer, nullable=False)
    scenario_name = Column(String(255), nullable=False)
    
    # Results
    median_timeline = Column(Float)
    median_cost = Column(Float)
    p25_timeline = Column(Float)
    p75_timeline = Column(Float)
    success_rate = Column(Float)
    
    # Impacts (null for baseline)
    timeline_impact = Column(Float, nullable=True)
    cost_impact = Column(Float, nullable=True)
    
    # Full distribution data (JSON)
    timeline_distribution = Column(JSON)
    cost_distribution = Column(JSON)
    
    # Metadata
    n_simulations = Column(Integer)
    created_at = Column(DateTime, default=datetime.utcnow)
    
    def __repr__(self):
        return f"<SimulationResult {self.scenario_name}>"

def save_simulation_result(result, trial_id, n_simulations, db_session):
    """Save simulation result to database."""
    db_result = SimulationResult(
        trial_id=trial_id,
        scenario_name=result.scenario_name,
        median_timeline=result.median_timeline,
        median_cost=result.median_cost,
        p25_timeline=result.p25_timeline,
        p75_timeline=result.p75_timeline,
        success_rate=result.success_rate,
        timeline_impact=result.timeline_impact,
        cost_impact=result.cost_impact,
        timeline_distribution=result.timeline_results[:100],  # Store sample
        cost_distribution=result.cost_results[:100],
        n_simulations=n_simulations
    )
    
    db_session.add(db_result)
    db_session.commit()
    
    return db_result.id
```

## Background Task Integration

### Celery Task Example

```python
from celery import Celery
from site_optimisation.mc_simulation import ScenarioRunner, prepare_sites_dataframe

celery_app = Celery('site360_tasks')

@celery_app.task(bind=True)
def run_simulation_async(self, trial_id, patients_target=600, n_simulations=1000):
    """
    Run simulation as background task.
    
    Args:
        self: Celery task instance
        trial_id: Trial ID
        patients_target: Target patient count
        n_simulations: Number of simulations
    
    Returns:
        Dict with simulation results
    """
    try:
        # Update task state
        self.update_state(state='PROGRESS', meta={'status': 'Loading data...'})
        
        # Load data
        sites = get_sites_for_trial(trial_id)
        sites_df = prepare_sites_dataframe(sites)
        
        # Initialize runner
        self.update_state(state='PROGRESS', meta={'status': 'Initializing simulator...'})
        runner = ScenarioRunner(
            sites_df=sites_df,
            patients_target=patients_target,
            n_simulations=n_simulations
        )
        
        # Run baseline
        self.update_state(state='PROGRESS', meta={'status': 'Running baseline...'})
        baseline = runner.run_baseline()
        
        # Run scenarios
        scenarios = []
        
        self.update_state(state='PROGRESS', meta={'status': 'Running dropout scenario...'})
        scenarios.append(runner.run_site_dropout(3))
        
        self.update_state(state='PROGRESS', meta={'status': 'Running underperformance scenario...'})
        scenarios.append(runner.run_site_underperformance(5, 0.4))
        
        # ... more scenarios
        
        # Save results to database
        self.update_state(state='PROGRESS', meta={'status': 'Saving results...'})
        # ... save to database
        
        return {
            'status': 'completed',
            'baseline': {
                'median_timeline': baseline.median_timeline,
                'median_cost': baseline.median_cost
            },
            'scenarios': [
                {
                    'name': s.scenario_name,
                    'median_timeline': s.median_timeline,
                    'timeline_impact': s.timeline_impact
                }
                for s in scenarios
            ]
        }
        
    except Exception as e:
        self.update_state(state='FAILURE', meta={'error': str(e)})
        raise
```

## Configuration Integration

### Using APISettings

```python
from site_optimisation.config import APISettings

def get_simulation_config():
    """Get simulation configuration from APISettings."""
    settings = APISettings()
    
    # If you add simulation settings to config.py
    return {
        'n_simulations': settings.mc_simulation_count,
        'max_months': settings.mc_max_duration,
        'random_seed': settings.seed
    }

# In your simulation code
config = get_simulation_config()
runner = ScenarioRunner(
    sites_df=sites_df,
    patients_target=600,
    n_simulations=config['n_simulations'],
    max_months=config['max_months']
)
```

## Frontend Integration

### React Component Example

```typescript
// API service
export const simulationService = {
  runBaseline: async (trialId: number) => {
    const response = await fetch(`/api/simulations/baseline`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ trial_id: trialId })
    });
    return response.json();
  },
  
  runScenario: async (trialId: number, scenarioType: string, parameters: any) => {
    const response = await fetch(`/api/simulations/scenario?trial_id=${trialId}`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ scenario_type: scenarioType, parameters })
    });
    return response.json();
  }
};

// React component
const SimulationDashboard = ({ trialId }) => {
  const [baseline, setBaseline] = useState(null);
  const [scenarios, setScenarios] = useState([]);
  
  useEffect(() => {
    simulationService.runBaseline(trialId)
      .then(data => setBaseline(data.data));
  }, [trialId]);
  
  const runScenario = async (type, params) => {
    const result = await simulationService.runScenario(trialId, type, params);
    setScenarios([...scenarios, result.data]);
  };
  
  return (
    <div>
      {baseline && (
        <div className="baseline-card">
          <h3>Baseline Results</h3>
          <p>Median Timeline: {baseline.median_timeline.toFixed(1)} months</p>
          <p>Median Cost: ${(baseline.median_cost / 1e6).toFixed(2)}M</p>
        </div>
      )}
      
      <button onClick={() => runScenario('site_dropout', { n_sites: 3 })}>
        Run Site Dropout Scenario
      </button>
      
      {/* Display scenarios */}
    </div>
  );
};
```

## Testing

```python
import pytest
from site_optimisation.mc_simulation import ScenarioRunner, prepare_sites_dataframe

@pytest.fixture
def sample_sites_data():
    return [
        {
            'id': 1,
            'name': 'Site A',
            'country': 'USA',
            'region': 'North America',
            'enrollment_capacity': 10,
            'historical_performance': {
                'enrollment_rate': 0.7,
                'cost_per_patient': 5000
            },
            'risk_profile': {
                'dropout_risk': 0.1
            }
        }
        # ... more sites
    ]

def test_baseline_simulation(sample_sites_data):
    sites_df = prepare_sites_dataframe(sample_sites_data)
    runner = ScenarioRunner(sites_df, patients_target=100, n_simulations=100)
    
    baseline = runner.run_baseline()
    
    assert baseline.median_timeline > 0
    assert baseline.median_cost > 0
    assert 0 <= baseline.success_rate <= 100

def test_site_dropout_scenario(sample_sites_data):
    sites_df = prepare_sites_dataframe(sample_sites_data)
    runner = ScenarioRunner(sites_df, patients_target=100)
    
    baseline = runner.run_baseline()
    dropout = runner.run_site_dropout(2)
    
    # Dropout should increase timeline
    assert dropout.timeline_impact > 0
```

## Best Practices

1. **Cache Baseline Results**: Run baseline once and reuse for multiple scenarios
2. **Use Background Tasks**: Run simulations asynchronously for better UX
3. **Store Results**: Save simulation results to avoid re-computation
4. **Error Handling**: Validate site data before running simulations
5. **Configuration**: Make simulation parameters configurable
6. **Monitoring**: Log simulation performance and errors
7. **Rate Limiting**: Limit concurrent simulations to manage resources

## Next Steps

1. Add API endpoints to your FastAPI application
2. Create database models for storing results
3. Build frontend components for visualization
4. Set up background task processing
5. Add monitoring and logging
6. Write comprehensive tests
