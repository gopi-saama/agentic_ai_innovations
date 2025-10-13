"""
Scenario Definitions and Runner for Monte Carlo Simulations

This module defines various clinical trial scenarios and provides functionality
to run and compare them against a baseline.
"""

import numpy as np
import pandas as pd
from typing import Dict, List, Optional, Tuple
from dataclasses import dataclass

from .simulator import TrialSimulator


# Simulation Constraints
MAX_COST_PER_PATIENT = 55000.0
MAX_TIMELINE_MONTHS = 28.0
MIN_DIVERSITY_SCORE = 0.15
MAX_QUALITY_RISK_PERCENTILE = 25.0
TARGET_ENROLLMENT = 590


@dataclass
class SimulationResult:
    """Results from a simulation run with comprehensive metrics."""
    scenario_name: str
    timeline_results: List[int]
    cost_results: List[float]
    cost_per_patient_results: List[float]
    diversity_results: List[float]
    quality_risk_results: List[float]
    enrollment_results: List[int]
    
    # Median values
    median_timeline: float
    median_cost: float
    median_cost_per_patient: float
    median_diversity: float
    median_quality_risk: float
    median_enrollment: float
    
    success_rate: float
    
    # Impact vs baseline (optional)
    timeline_impact: Optional[float] = None
    cost_impact: Optional[float] = None
    cost_per_patient_impact: Optional[float] = None
    diversity_impact: Optional[float] = None
    quality_risk_impact: Optional[float] = None
    enrollment_impact: Optional[float] = None

    # Special values for certain scenarios
    budget_cap: Optional[float] = None
    target_timeline: Optional[float] = None
    success_probability: Optional[float] = None
    
    @property
    def p25_timeline(self) -> float:
        """25th percentile of timeline."""
        return np.percentile(self.timeline_results, 25) if self.timeline_results else 0
    
    @property
    def p75_timeline(self) -> float:
        """75th percentile of timeline."""
        return np.percentile(self.timeline_results, 75) if self.timeline_results else 0
    
    @property
    def p25_cost(self) -> float:
        """25th percentile of cost."""
        return np.percentile(self.cost_results, 25) if self.cost_results else 0
    
    @property
    def p75_cost(self) -> float:
        """75th percentile of cost."""
        return np.percentile(self.cost_results, 75) if self.cost_results else 0

    @property
    def p90_cost(self) -> float:
        """90th percentile of cost (worst-case)."""
        return np.percentile(self.cost_results, 90) if self.cost_results else 0

    @property
    def p90_timeline(self) -> float:
        """90th percentile of timeline (worst-case)."""
        return np.percentile(self.timeline_results, 90) if self.timeline_results else 0

    @property
    def p10_diversity(self) -> float:
        """10th percentile of diversity (worst-case)."""
        return np.percentile(self.diversity_results, 10) if self.diversity_results else 0

    @property
    def p90_quality_risk(self) -> float:
        """90th percentile of quality risk (worst-case)."""
        return np.percentile(self.quality_risk_results, 90) if self.quality_risk_results else 0
    
    @property
    def meets_constraints(self) -> bool:
        """Check if simulation results meet all constraints."""
        return (
            self.median_cost_per_patient <= MAX_COST_PER_PATIENT and
            self.median_timeline <= MAX_TIMELINE_MONTHS and
            self.median_diversity >= MIN_DIVERSITY_SCORE and
            self.median_quality_risk <= MAX_QUALITY_RISK_PERCENTILE and
            self.median_enrollment >= TARGET_ENROLLMENT
        )
    
    def get_constraint_violations(self) -> Dict[str, Dict[str, float]]:
        """Get detailed constraint violations."""
        violations = {}
        if self.median_cost_per_patient > MAX_COST_PER_PATIENT:
            violations['cost_per_patient'] = {
                'actual': self.median_cost_per_patient,
                'limit': MAX_COST_PER_PATIENT,
                'violation': self.median_cost_per_patient - MAX_COST_PER_PATIENT
            }
        if self.median_timeline > MAX_TIMELINE_MONTHS:
            violations['timeline'] = {
                'actual': self.median_timeline,
                'limit': MAX_TIMELINE_MONTHS,
                'violation': self.median_timeline - MAX_TIMELINE_MONTHS
            }
        if self.median_diversity < MIN_DIVERSITY_SCORE:
            violations['diversity'] = {
                'actual': self.median_diversity,
                'limit': MIN_DIVERSITY_SCORE,
                'violation': MIN_DIVERSITY_SCORE - self.median_diversity
            }
        if self.median_quality_risk > MAX_QUALITY_RISK_PERCENTILE:
            violations['quality_risk'] = {
                'actual': self.median_quality_risk,
                'limit': MAX_QUALITY_RISK_PERCENTILE,
                'violation': self.median_quality_risk - MAX_QUALITY_RISK_PERCENTILE
            }
        if self.median_enrollment < TARGET_ENROLLMENT:
            violations['enrollment'] = {
                'actual': self.median_enrollment,
                'limit': TARGET_ENROLLMENT,
                'violation': TARGET_ENROLLMENT - self.median_enrollment
            }
        return violations


class ScenarioRunner:
    """
    Manages and runs different clinical trial scenarios.
    """
    
    def __init__(
        self,
        sites_df: pd.DataFrame,
        patients_target: int,
        n_simulations: int = 1000,
        max_months: int = 120,
        enable_parallel: Optional[bool] = None,
        n_jobs: Optional[int] = None
    ):
        """
        Initialize the scenario runner.
        
        Args:
            sites_df: DataFrame containing site information
            patients_target: Target number of patients
            n_simulations: Number of Monte Carlo simulations per scenario
            max_months: Maximum simulation duration
            enable_parallel: Enable parallel processing (default: from config)
            n_jobs: Number of parallel jobs (default: from config)
        """
        self.sites_df = sites_df
        self.patients_target = patients_target
        self.n_simulations = n_simulations
        self.max_months = max_months
        self.enable_parallel = enable_parallel
        self.n_jobs = n_jobs
        self.baseline_result: Optional[SimulationResult] = None
    
    def run_baseline(self) -> SimulationResult:
        """
        Run baseline simulation without any modifications.
        
        Returns:
            SimulationResult for baseline scenario
        """
        simulator = TrialSimulator(self.sites_df, self.patients_target, self.max_months)
        timeline, cost, cost_per_patient, diversity, quality_risk, enrollment = simulator.run_monte_carlo(
            self.n_simulations,
            enable_parallel=self.enable_parallel,
            n_jobs=self.n_jobs
        )
        
        result = self._create_result("Baseline", timeline, cost, cost_per_patient, diversity, quality_risk, enrollment)
        self.baseline_result = result
        return result
    
    def run_site_dropout(self, n_sites_dropped: int, random_state: int = 42) -> SimulationResult:
        """
        Simulate scenario where N sites drop out unexpectedly.
        
        Args:
            n_sites_dropped: Number of sites to remove
            random_state: Random seed for reproducibility
        
        Returns:
            SimulationResult for this scenario
        """
        modified_sites = self.sites_df.sample(
            n=len(self.sites_df) - n_sites_dropped,
            random_state=random_state
        )
        
        simulator = TrialSimulator(modified_sites, self.patients_target, self.max_months)
        timeline, cost, cost_per_patient, diversity, quality_risk, enrollment = simulator.run_monte_carlo(
            self.n_simulations,
            enable_parallel=self.enable_parallel,
            n_jobs=self.n_jobs
        )
        
        return self._create_result(
            f"Site Dropout ({n_sites_dropped} sites)",
            timeline, cost, cost_per_patient, diversity, quality_risk, enrollment
        )
    
    def run_site_underperformance(
        self,
        n_sites: int,
        performance_reduction: float,
        random_state: int = 1
    ) -> SimulationResult:
        """
        Simulate scenario where N sites underperform.
        
        Args:
            n_sites: Number of underperforming sites
            performance_reduction: Fraction of performance reduction (e.g., 0.4 for 40% drop)
            random_state: Random seed for reproducibility
        
        Returns:
            SimulationResult for this scenario
        """
        modified_sites = self.sites_df.copy()
        underperforming_indices = modified_sites.sample(
            n=n_sites,
            random_state=random_state
        ).index
        
        modified_sites.loc[underperforming_indices, 'enrollment_rate'] *= (1 - performance_reduction)
        
        simulator = TrialSimulator(modified_sites, self.patients_target, self.max_months)
        timeline, cost, cost_per_patient, diversity, quality_risk, enrollment = simulator.run_monte_carlo(
            self.n_simulations,
            enable_parallel=self.enable_parallel,
            n_jobs=self.n_jobs
        )
        
        return self._create_result(
            f"Site Underperformance ({n_sites} sites, {performance_reduction*100:.0f}% drop)",
            timeline, cost, cost_per_patient, diversity, quality_risk, enrollment
        )
    
    def run_timeline_acceleration(self, acceleration_factor: float) -> SimulationResult:
        """
        Calculate probability of meeting accelerated timeline target.

        Args:
            acceleration_factor: Target acceleration (e.g., 0.75 for 25% faster)

        Returns:
            A SimulationResult object containing the success probability.
        """
        if not self.baseline_result or not self.baseline_result.timeline_results:
            raise ValueError("Baseline must be run first and have results.")

        target_timeline = self.baseline_result.median_timeline * acceleration_factor
        successful_runs = np.sum(
            np.array(self.baseline_result.timeline_results) <= target_timeline
        )
        probability = (successful_runs / len(self.baseline_result.timeline_results)) * 100

        return SimulationResult(
            scenario_name=f'Timeline Acceleration ({(1-acceleration_factor)*100:.0f}% faster)',
            timeline_results=[], cost_results=[], cost_per_patient_results=[],
            diversity_results=[], quality_risk_results=[], enrollment_results=[],
            median_timeline=self.baseline_result.median_timeline, # For context
            median_cost=0, median_cost_per_patient=0, median_diversity=0, median_quality_risk=0, median_enrollment=0,
            success_rate=0, # Not applicable in the same way
            target_timeline=target_timeline,
            success_probability=probability
        )
    
    def run_geographic_shift(
        self,
        from_region: str,
        to_region: str,
        capacity_shift_percent: float
    ) -> SimulationResult:
        """
        Simulate shifting enrollment capacity between regions.
        
        Args:
            from_region: Source region
            to_region: Destination region
            capacity_shift_percent: Percentage of capacity to shift (0-1)
        
        Returns:
            SimulationResult for this scenario
        """
        modified_sites = self.sites_df.copy()
        from_mask = modified_sites['region'] == from_region
        to_mask = modified_sites['region'] == to_region
        
        # Calculate capacity to shift
        capacity_to_shift = modified_sites.loc[from_mask, 'enrollment_capacity'].sum() * capacity_shift_percent
        
        # Reduce from source region
        current_from_capacity = modified_sites.loc[from_mask, 'enrollment_capacity'].sum()
        if current_from_capacity > 0:
            reduction_factor = 1 - (capacity_to_shift / current_from_capacity)
            new_capacity = (modified_sites.loc[from_mask, 'enrollment_capacity'] * reduction_factor).round().astype(int)
            modified_sites.loc[from_mask, 'enrollment_capacity'] = new_capacity
        
        # Add to destination region
        current_to_capacity = modified_sites.loc[to_mask, 'enrollment_capacity'].sum()
        if current_to_capacity > 0:
            proportional_increase = (
                modified_sites.loc[to_mask, 'enrollment_capacity'] / current_to_capacity
            ) * capacity_to_shift
            modified_sites.loc[to_mask, 'enrollment_capacity'] += proportional_increase.round().astype(int)
        
        simulator = TrialSimulator(modified_sites, self.patients_target, self.max_months)
        timeline, cost, cost_per_patient, diversity, quality_risk, enrollment = simulator.run_monte_carlo(
            self.n_simulations,
            enable_parallel=self.enable_parallel,
            n_jobs=self.n_jobs
        )
        
        return self._create_result(
            f"Geographic Shift ({capacity_shift_percent*100:.0f}% from {from_region} to {to_region})",
            timeline, cost, cost_per_patient, diversity, quality_risk, enrollment
        )
    
    def run_regulatory_delay(
        self,
        country: str,
        delay_months: int
    ) -> SimulationResult:
        """
        Simulate regulatory activation delay in a specific country.
        
        Args:
            country: Country name
            delay_months: Number of months delay
        
        Returns:
            SimulationResult for this scenario
        """
        simulator = TrialSimulator(self.sites_df, self.patients_target, self.max_months)
        timeline, cost, cost_per_patient, diversity, quality_risk, enrollment = simulator.run_monte_carlo(
            self.n_simulations,
            enable_parallel=self.enable_parallel,
            n_jobs=self.n_jobs,
            activation_delay_months={country: delay_months}
        )
        
        return self._create_result(
            f"Regulatory Delay ({delay_months} months in {country})",
            timeline, cost, cost_per_patient, diversity, quality_risk, enrollment
        )
    
    def run_budget_cut(self, budget_cut_percent: float) -> SimulationResult:
        """
        Simulate budget constraint scenario.

        Args:
            budget_cut_percent: Percentage budget reduction (0-1)

        Returns:
            SimulationResult for this scenario, including the budget cap.
        """
        if not self.baseline_result:
            raise ValueError("Must run baseline first")

        budget_cap = self.baseline_result.median_cost * (1 - budget_cut_percent)

        simulator = TrialSimulator(self.sites_df, self.patients_target, self.max_months)
        timeline, cost, cost_per_patient, diversity, quality_risk, enrollment = simulator.run_monte_carlo(
            self.n_simulations,
            enable_parallel=self.enable_parallel,
            n_jobs=self.n_jobs,
            budget_cap=budget_cap
        )

        result = self._create_result(
            f'Budget Cut ({budget_cut_percent*100:.0f}%)',
            timeline, cost, cost_per_patient, diversity, quality_risk, enrollment
        )
        
        # Add the budget_cap to the result for context
        result.budget_cap = budget_cap
        return result
    
    def run_increased_dropout(
        self,
        dropout_increase_percent: float
    ) -> SimulationResult:
        """
        Simulate increased site dropout rate.
        
        Args:
            dropout_increase_percent: Percentage increase in dropout (e.g., 0.15 for 15%)
        
        Returns:
            SimulationResult for this scenario
        """
        modified_sites = self.sites_df.copy()
        modified_sites['dropout_risk'] *= (1 + dropout_increase_percent)
        
        simulator = TrialSimulator(modified_sites, self.patients_target, self.max_months)
        timeline, cost, cost_per_patient, diversity, quality_risk, enrollment = simulator.run_monte_carlo(
            self.n_simulations,
            enable_parallel=self.enable_parallel,
            n_jobs=self.n_jobs
        )
        
        return self._create_result(
            f"Increased Dropout ({dropout_increase_percent*100:.0f}% higher)",
            timeline, cost, cost_per_patient, diversity, quality_risk, enrollment
        )
    
    def run_supply_disruption(
        self,
        disruption_start_month: int,
        disruption_duration_months: int
    ) -> SimulationResult:
        """
        Simulate supply chain disruption.
        
        Args:
            disruption_start_month: Month when disruption starts
            disruption_duration_months: Duration of disruption
        
        Returns:
            SimulationResult for this scenario
        """
        disruption_months = list(range(
            disruption_start_month,
            disruption_start_month + disruption_duration_months
        ))
        
        simulator = TrialSimulator(self.sites_df, self.patients_target, self.max_months)
        timeline, cost, cost_per_patient, diversity, quality_risk, enrollment = simulator.run_monte_carlo(
            self.n_simulations,
            enable_parallel=self.enable_parallel,
            n_jobs=self.n_jobs,
            supply_disruption_months=disruption_months
        )
        
        return self._create_result(
            f"Supply Disruption ({disruption_duration_months} months starting month {disruption_start_month})",
            timeline, cost, cost_per_patient, diversity, quality_risk, enrollment
        )
    
    def run_seasonal_variation(
        self,
        months: List[int],
        regions: List[str],
        multiplier: float
    ) -> SimulationResult:
        """
        Simulate seasonal enrollment variations.
        
        Args:
            months: List of months affected (0-11, where 0=Jan)
            regions: List of region names affected
            multiplier: Enrollment rate multiplier (e.g., 0.5 for 50% drop)
        
        Returns:
            SimulationResult for this scenario
        """
        seasonality_config = {
            'months': months,
            'regions': regions,
            'multiplier': multiplier
        }
        
        simulator = TrialSimulator(self.sites_df, self.patients_target, self.max_months)
        timeline, cost, cost_per_patient, diversity, quality_risk, enrollment = simulator.run_monte_carlo(
            self.n_simulations,
            enable_parallel=self.enable_parallel,
            n_jobs=self.n_jobs,
            seasonality_config=seasonality_config
        )
        
        return self._create_result(
            f"Seasonal Variation ({(1-multiplier)*100:.0f}% drop in {', '.join(regions)})",
            timeline, cost, cost_per_patient, diversity, quality_risk, enrollment
        )
    
    def _create_result(
        self,
        scenario_name: str,
        timeline: List[int],
        cost: List[float],
        cost_per_patient: List[float],
        diversity: List[float],
        quality_risk: List[float],
        enrollment: List[int]
    ) -> SimulationResult:
        """Create a SimulationResult with impact calculations for all metrics."""
        # Calculate medians
        median_timeline = np.median(timeline) if timeline else 0
        median_cost = np.median(cost) if cost else 0
        median_cost_per_patient = np.median(cost_per_patient) if cost_per_patient else 0
        median_diversity = np.median(diversity) if diversity else 0
        median_quality_risk = np.median(quality_risk) if quality_risk else 0
        median_enrollment = np.median(enrollment) if enrollment else 0
        
        success_rate = len(timeline) / self.n_simulations * 100
        
        # Calculate impacts vs baseline
        timeline_impact = None
        cost_impact = None
        cost_per_patient_impact = None
        diversity_impact = None
        quality_risk_impact = None
        enrollment_impact = None
        
        if self.baseline_result and scenario_name != "Baseline":
            timeline_impact = median_timeline - self.baseline_result.median_timeline
            cost_impact = median_cost - self.baseline_result.median_cost
            cost_per_patient_impact = median_cost_per_patient - self.baseline_result.median_cost_per_patient
            diversity_impact = median_diversity - self.baseline_result.median_diversity
            quality_risk_impact = median_quality_risk - self.baseline_result.median_quality_risk
            enrollment_impact = median_enrollment - self.baseline_result.median_enrollment
        
        return SimulationResult(
            scenario_name=scenario_name,
            timeline_results=timeline,
            cost_results=cost,
            cost_per_patient_results=cost_per_patient,
            diversity_results=diversity,
            quality_risk_results=quality_risk,
            enrollment_results=enrollment,
            median_timeline=median_timeline,
            median_cost=median_cost,
            median_cost_per_patient=median_cost_per_patient,
            median_diversity=median_diversity,
            median_quality_risk=median_quality_risk,
            median_enrollment=median_enrollment,
            success_rate=success_rate,
            timeline_impact=timeline_impact,
            cost_impact=cost_impact,
            cost_per_patient_impact=cost_per_patient_impact,
            diversity_impact=diversity_impact,
            quality_risk_impact=quality_risk_impact,
            enrollment_impact=enrollment_impact,
        )
