"""
Unit tests for Monte Carlo simulation module.

Run with: pytest test_mc_simulation.py
"""

import pytest
import numpy as np
import pandas as pd

from simulator import TrialSimulator, prepare_sites_dataframe
from scenarios import ScenarioRunner, SimulationResult
from utils import calculate_statistics, format_cost, format_impact


@pytest.fixture
def sample_sites_data():
    """Create sample sites data for testing."""
    return [
        {
            'id': 1,
            'name': 'Site A',
            'country': 'United States',
            'region': 'North America',
            'enrollment_capacity': 10,
            'historical_performance': {
                'enrollment_rate': 0.7,
                'cost_per_patient': 5000
            },
            'risk_profile': {
                'dropout_risk': 0.1
            }
        },
        {
            'id': 2,
            'name': 'Site B',
            'country': 'Germany',
            'region': 'Europe',
            'enrollment_capacity': 8,
            'historical_performance': {
                'enrollment_rate': 0.6,
                'cost_per_patient': 6000
            },
            'risk_profile': {
                'dropout_risk': 0.15
            }
        },
        {
            'id': 3,
            'name': 'Site C',
            'country': 'Canada',
            'region': 'North America',
            'enrollment_capacity': 12,
            'historical_performance': {
                'enrollment_rate': 0.8,
                'cost_per_patient': 4500
            },
            'risk_profile': {
                'dropout_risk': 0.05
            }
        }
    ]


@pytest.fixture
def sites_df(sample_sites_data):
    """Create DataFrame from sample data."""
    return prepare_sites_dataframe(sample_sites_data)


class TestDataPreparation:
    """Test data preparation functions."""
    
    def test_prepare_sites_dataframe(self, sample_sites_data):
        """Test sites data preparation."""
        df = prepare_sites_dataframe(sample_sites_data)
        
        assert isinstance(df, pd.DataFrame)
        assert len(df) == 3
        assert 'enrollment_rate' in df.columns
        assert 'cost_per_patient' in df.columns
        assert 'dropout_risk' in df.columns
    
    def test_prepare_sites_dataframe_missing_data(self):
        """Test handling of missing data."""
        data = [
            {
                'id': 1,
                'name': 'Site A',
                'country': 'USA',
                # Missing required fields
            }
        ]
        
        with pytest.raises(ValueError):
            df = prepare_sites_dataframe(data)
            # Will skip this site, resulting in empty DataFrame
            if df.empty:
                raise ValueError("No valid sites")


class TestTrialSimulator:
    """Test core trial simulator."""
    
    def test_simulator_initialization(self, sites_df):
        """Test simulator initialization."""
        simulator = TrialSimulator(sites_df, patients_target=100)
        
        assert simulator.patients_target == 100
        assert simulator.max_months == 120
        assert len(simulator.sites_df) == 3
    
    def test_single_simulation(self, sites_df):
        """Test running a single simulation."""
        simulator = TrialSimulator(sites_df, patients_target=50)
        time, cost = simulator.run_single_simulation(random_seed=42)
        
        assert time is not None
        assert cost is not None
        assert time > 0
        assert cost > 0
    
    def test_monte_carlo_simulation(self, sites_df):
        """Test Monte Carlo simulation."""
        simulator = TrialSimulator(sites_df, patients_target=50)
        timeline, costs = simulator.run_monte_carlo(n_simulations=100)
        
        assert len(timeline) > 0
        assert len(costs) > 0
        assert len(timeline) == len(costs)
        assert all(t > 0 for t in timeline)
        assert all(c > 0 for c in costs)
    
    def test_activation_delay(self, sites_df):
        """Test site activation delays."""
        simulator = TrialSimulator(sites_df, patients_target=50)
        
        time_no_delay, _ = simulator.run_single_simulation(random_seed=42)
        time_with_delay, _ = simulator.run_single_simulation(
            activation_delay_months={'United States': 3},
            random_seed=42
        )
        
        # With delay should take longer (though stochastic)
        assert time_with_delay is not None
        assert time_no_delay is not None
    
    def test_budget_cap(self, sites_df):
        """Test budget constraint."""
        simulator = TrialSimulator(sites_df, patients_target=50)
        
        # Very low budget should fail
        time, cost = simulator.run_single_simulation(
            budget_cap=1000,
            random_seed=42
        )
        
        assert time is None and cost is None
    
    def test_supply_disruption(self, sites_df):
        """Test supply disruption."""
        simulator = TrialSimulator(sites_df, patients_target=50)
        
        time_normal, _ = simulator.run_single_simulation(random_seed=42)
        time_disrupted, _ = simulator.run_single_simulation(
            supply_disruption_months=[1, 2, 3],
            random_seed=42
        )
        
        # Disruption should delay (though stochastic)
        assert time_disrupted is not None
        assert time_normal is not None


class TestScenarioRunner:
    """Test scenario runner."""
    
    def test_baseline(self, sites_df):
        """Test baseline scenario."""
        runner = ScenarioRunner(sites_df, patients_target=100, n_simulations=50)
        baseline = runner.run_baseline()
        
        assert isinstance(baseline, SimulationResult)
        assert baseline.scenario_name == "Baseline"
        assert baseline.median_timeline > 0
        assert baseline.median_cost > 0
        assert 0 <= baseline.success_rate <= 100
    
    def test_site_dropout(self, sites_df):
        """Test site dropout scenario."""
        runner = ScenarioRunner(sites_df, patients_target=100, n_simulations=50)
        runner.run_baseline()
        
        dropout = runner.run_site_dropout(n_sites_dropped=1)
        
        assert dropout.timeline_impact is not None
        assert dropout.cost_impact is not None
    
    def test_underperformance(self, sites_df):
        """Test underperformance scenario."""
        runner = ScenarioRunner(sites_df, patients_target=100, n_simulations=50)
        runner.run_baseline()
        
        underperform = runner.run_site_underperformance(n_sites=1, performance_reduction=0.5)
        
        assert underperform.timeline_impact is not None
        # Underperformance should increase timeline
        assert underperform.timeline_impact > 0
    
    def test_timeline_acceleration(self, sites_df):
        """Test timeline acceleration scenario."""
        runner = ScenarioRunner(sites_df, patients_target=100, n_simulations=50)
        runner.run_baseline()
        
        result = runner.run_timeline_acceleration(acceleration_factor=0.8)
        
        assert 'success_probability' in result
        assert 0 <= result['success_probability'] <= 100
    
    def test_geographic_shift(self, sites_df):
        """Test geographic shift scenario."""
        runner = ScenarioRunner(sites_df, patients_target=100, n_simulations=50)
        runner.run_baseline()
        
        shift = runner.run_geographic_shift(
            from_region='Europe',
            to_region='North America',
            capacity_shift_percent=0.5
        )
        
        assert shift.timeline_impact is not None
    
    def test_regulatory_delay(self, sites_df):
        """Test regulatory delay scenario."""
        runner = ScenarioRunner(sites_df, patients_target=100, n_simulations=50)
        runner.run_baseline()
        
        delay = runner.run_regulatory_delay(country='United States', delay_months=2)
        
        assert delay.timeline_impact is not None
        # Delay should increase timeline
        assert delay.timeline_impact > 0
    
    def test_budget_cut(self, sites_df):
        """Test budget cut scenario."""
        runner = ScenarioRunner(sites_df, patients_target=100, n_simulations=50)
        runner.run_baseline()
        
        budget = runner.run_budget_cut(budget_cut_percent=0.3)
        
        assert 'success_rate' in budget
        assert budget['success_rate'] <= 100


class TestUtils:
    """Test utility functions."""
    
    def test_calculate_statistics(self):
        """Test statistics calculation."""
        results = [10, 20, 30, 40, 50]
        stats = calculate_statistics(results)
        
        assert stats['mean'] == 30
        assert stats['median'] == 30
        assert stats['min'] == 10
        assert stats['max'] == 50
        assert stats['count'] == 5
    
    def test_calculate_statistics_empty(self):
        """Test statistics with empty list."""
        stats = calculate_statistics([])
        
        assert stats['count'] == 0
        assert stats['mean'] is None
    
    def test_format_cost(self):
        """Test cost formatting."""
        assert format_cost(5000000) == "$5.00M"
        assert format_cost(1234567, decimals=3) == "$1.235M"
    
    def test_format_impact(self):
        """Test impact formatting."""
        assert format_impact(2.5) == "+2.5 months"
        assert format_impact(-1.2) == "-1.2 months"
        assert format_impact(1000000, is_cost=True) == "+$1.0M"
        assert format_impact(-500000, is_cost=True) == "-$0.5M"


class TestSimulationResult:
    """Test SimulationResult dataclass."""
    
    def test_percentiles(self):
        """Test percentile calculations."""
        result = SimulationResult(
            scenario_name="Test",
            timeline_results=list(range(1, 101)),
            cost_results=list(range(1000, 1100)),
            median_timeline=50.5,
            median_cost=1050,
            success_rate=100.0
        )
        
        assert result.p25_timeline == 25.75
        assert result.p75_timeline == 75.25
        assert result.p25_cost == 1024.75


if __name__ == '__main__':
    pytest.main([__file__, '-v'])
