"""
Monte Carlo Simulation Engine for Clinical Trial Scenarios

This module provides the core simulation engine for running Monte Carlo simulations
on clinical trial scenarios. It models site activations, patient enrollment, costs,
and various risk factors.
"""

import numpy as np
import pandas as pd
from typing import Dict, List, Optional, Tuple, Any
from joblib import Parallel, delayed

from backend.site_optimisation.config import settings


class TrialSimulator:
    """
    Core simulation engine for clinical trial Monte Carlo simulations.
    
    Attributes:
        sites_df: DataFrame containing site information
        patients_target: Target number of patients to enroll
        max_months: Maximum duration of the simulation in months
    """
    
    def __init__(
        self,
        sites_df: pd.DataFrame,
        patients_target: Optional[int] = None,
        max_months: Optional[int] = None,
        constraints: Optional[Dict[str, Any]] = None
    ):
        """
        Initialize the trial simulator.
        
        Args:
            sites_df: DataFrame with columns: id, name, country, region, 
                     enrollment_capacity, enrollment_rate, cost_per_patient, dropout_risk
            patients_target: Target number of patients to enroll
            max_months: Maximum simulation duration in months
        """
        self.sites_df = sites_df.copy()
        self.patients_target = patients_target
        self.max_months = max_months
        self._validate_sites_data()
    
    def _validate_sites_data(self):
        """Validate that the sites DataFrame has all required columns."""
        required_columns = [
            'id', 'name', 'country', 'region',
            'enrollment_capacity', 'enrollment_rate',
            'cost_per_patient', 'deviation_rate', 'dropout_risk', 'avg_trial_duration'
        ]
        missing_columns = set(required_columns) - set(self.sites_df.columns)
        if missing_columns:
            raise ValueError(f"Missing required columns: {missing_columns}")
    
    def run_single_simulation(
        self,
        activation_delay_months: Optional[Dict[str, int]] = None,
        budget_cap: Optional[float] = None,
        supply_disruption_months: Optional[List[int]] = None,
        seasonality_config: Optional[Dict] = None,
        random_seed: Optional[int] = None
    ) -> Tuple[Optional[int], Optional[float], Optional[float], Optional[float], Optional[float], Optional[int]]:
        """
        Run a single simulation of a clinical trial.
        
        Args:
            activation_delay_months: Dict mapping country names to delay in months
            budget_cap: Maximum budget allowed (simulation fails if exceeded)
            supply_disruption_months: List of months when supply is disrupted
            seasonality_config: Dict with 'months', 'regions', and 'multiplier' keys
                               to model seasonal enrollment variations
            random_seed: Random seed for reproducibility
        
        Returns:
            Tuple of (completion_time_months, total_cost, cost_per_patient, diversity, quality_risk, enrollment)
            or (None, None, None, None, None, None) if failed
        """
        rng = np.random.default_rng(random_seed)
        
        total_patients = 0
        total_cost = 0
        month = 0
        
        # Initialize active sites tracking
        active_sites = self.sites_df.copy()
        active_sites['is_active'] = True
        
        # Set up activation delays
        if activation_delay_months:
            active_sites['activation_month'] = 0
            for country, delay in activation_delay_months.items():
                active_sites.loc[active_sites['country'] == country, 'activation_month'] = delay
        else:
            active_sites['activation_month'] = 0
        
        # Main simulation loop
        while total_patients < self.patients_target and month < self.max_months:
            month += 1
            
            # Process site dropouts
            self._process_site_dropouts(active_sites, rng)
            
            # Get currently active sites
            currently_active_sites = active_sites[
                (active_sites['is_active']) & 
                (active_sites['activation_month'] < month)
            ]
            
            if currently_active_sites.empty:
                continue
            
            # Calculate enrollment for this month
            patients_this_month, cost_this_month = self._calculate_monthly_enrollment(
                currently_active_sites,
                month,
                supply_disruption_months,
                seasonality_config,
                rng
            )
            
            total_patients += patients_this_month
            total_cost += cost_this_month
            
            # Check budget constraint
            if budget_cap and total_cost > budget_cap:
                return None, None, None, None, None, None
        
        # Check if target was met
        if total_patients >= self.patients_target:
            # Calculate additional metrics
            cost_per_patient = total_cost / total_patients if total_patients > 0 else 0
            diversity = self._calculate_diversity(active_sites[active_sites['is_active']])
            quality_risk = self._calculate_quality_risk(active_sites[active_sites['is_active']])
            
            return month, total_cost, cost_per_patient, diversity, quality_risk, total_patients
        else:
            return None, None, None, None, None, None
    
    def _process_site_dropouts(self, active_sites: pd.DataFrame, rng: np.random.Generator) -> None:
        """
        Process site dropouts based on dropout risk using a vectorized approach.

        Args:
            active_sites: DataFrame of active sites (modified in place).
            rng: The random number generator instance.
        """
        active_mask = active_sites['is_active'].values
        if not np.any(active_mask):
            return

        # Get dropout risks for currently active sites
        risks = active_sites.loc[active_mask, 'dropout_risk'].values

        # Convert annual dropout risk to monthly
        monthly_dropout_risks = 1 - (1 - risks) ** (1/12)

        # Generate random numbers for all active sites at once
        dropout_rolls = rng.random(size=len(monthly_dropout_risks))

        # Determine which sites drop out
        sites_that_dropped = dropout_rolls < monthly_dropout_risks

        # Get the original indices of the sites that will be deactivated
        indices_to_deactivate = active_sites.index[active_mask][sites_that_dropped]

        # Update the DataFrame
        if not indices_to_deactivate.empty:
            active_sites.loc[indices_to_deactivate, 'is_active'] = False
    
    def _calculate_monthly_enrollment(
        self,
        sites: pd.DataFrame,
        month: int,
        supply_disruption_months: Optional[List[int]] = None,
        seasonality_config: Optional[Dict] = None,
        rng: Optional[np.random.Generator] = None
    ) -> Tuple[int, float]:
        """
        Calculate the number of patients enrolled and cost for a given month.
        
        Args:
            sites: DataFrame of active sites
            month: Current simulation month
            supply_disruption_months: List of months with supply disruptions
            seasonality_config: Seasonality configuration
        
        Returns:
            Tuple of (patients_enrolled, cost)
        """
        # Check for supply disruption
        is_disrupted = supply_disruption_months and month in supply_disruption_months
        
        if is_disrupted:
            return 0, 0
        
        # Calculate monthly enrollment pace for each site
        capacities = sites['enrollment_capacity'].values
        rates = sites['enrollment_rate'].values
        durations = sites['avg_trial_duration'].values

        # Avoid division by zero for duration
        durations[durations == 0] = 18  # Fallback to 18 months

        # Pace: (total capacity * achievement rate) / duration = patients per month
        monthly_pace = (capacities * rates) / durations

        # Apply seasonality adjustments to the monthly pace
        if seasonality_config:
            monthly_pace = self._apply_seasonality(monthly_pace, sites, month, seasonality_config)
        
        # Ensure pace is not negative
        monthly_pace = np.clip(monthly_pace, 0, None)

        # Use the provided random generator if available
        rand_gen = rng if rng is not None else np.random.default_rng()

        # Sample from Poisson distribution, as it's suitable for rates (events per interval)
        # This simulates the random number of patients enrolled per site in a month
        enrolled_vector = rand_gen.poisson(lam=monthly_pace)
        
        # Calculate total patients and cost
        patients_enrolled = np.sum(enrolled_vector)
        cost = np.sum(enrolled_vector * sites['cost_per_patient'].values)
        
        return int(patients_enrolled), float(cost)
    
    def _apply_seasonality(
        self,
        rates: np.ndarray,
        sites: pd.DataFrame,
        month: int,
        seasonality_config: Dict
    ) -> np.ndarray:
        """
        Apply seasonality adjustments to enrollment rates.
        
        Args:
            rates: Array of enrollment rates
            sites: DataFrame of sites
            month: Current simulation month
            seasonality_config: Dict with 'months', 'regions', and 'multiplier'
        
        Returns:
            Adjusted enrollment rates
        """
        current_month_of_year = (month - 1) % 12
        
        if current_month_of_year in seasonality_config['months']:
            region_mask = sites['region'].isin(seasonality_config['regions']).values
            rates = rates.copy()
            rates[region_mask] *= seasonality_config['multiplier']
        
        return rates
    
    def _calculate_diversity(self, sites: pd.DataFrame) -> float:
        """
        Calculate diversity index based on geographic distribution.
        
        Args:
            sites: DataFrame of active sites
        
        Returns:
            Diversity index (0-1 scale)
        """
        if sites.empty:
            return 0.0
        
        num_sites = len(sites)
        regions = len(set(sites['region'].values))
        countries = len(set(sites['country'].values))
        
        # Calculate diversity using same formula as optimization
        diversity_index = (np.sqrt(regions * countries) / num_sites) if num_sites > 0 else 0
        
        return diversity_index
    
    def _calculate_quality_risk(self, sites: pd.DataFrame) -> float:
        """
        Calculate average quality risk percentile.
        
        Args:
            sites: DataFrame of active sites
        
        Returns:
            Average quality risk as percentile (0-100)
        """
        if sites.empty:
            return 100.0  # Maximum risk if no sites
        
        # Use deviation_rate as proxy for quality risk (convert to percentile)
        total_risk = sites['deviation_rate'].sum()
        avg_risk = total_risk / len(sites) if len(sites) > 0 else 1.0
        
        # Convert to percentile (0-100 scale)
        return avg_risk * 100
    
    def _run_single_simulation_wrapper(
        self,
        sim_seed: int,
        **kwargs
    ) -> Optional[Tuple[int, float, float, float, float, int]]:
        """
        Wrapper for run_single_simulation to use with parallel processing.
        Returns None if simulation fails, otherwise returns the full result tuple.
        
        Args:
            sim_seed: Random seed for this simulation
            **kwargs: Additional arguments passed to run_single_simulation
        
        Returns:
            Tuple of results or None if failed
        """
        sim_kwargs = kwargs.copy()
        sim_kwargs['random_seed'] = sim_seed
        return self.run_single_simulation(**sim_kwargs)
    
    def run_monte_carlo(
        self,
        n_simulations: int = 1000,
        enable_parallel: Optional[bool] = None,
        n_jobs: Optional[int] = None,
        **kwargs
    ) -> Tuple[List[int], List[float], List[float], List[float], List[float], List[int]]:
        """
        Run multiple Monte Carlo simulations and collect results.
        
        Args:
            n_simulations: Number of simulations to run
            enable_parallel: Enable parallel processing (default: from config)
            n_jobs: Number of parallel jobs (default: from config, -1 = all CPUs)
            **kwargs: Additional arguments passed to run_single_simulation
        
        Returns:
            Tuple of (timeline_results, cost_results, cost_per_patient_results, 
                     diversity_results, quality_risk_results, enrollment_results)
        
        Note:
            Only successful simulations (non-None results) are included in the output.
            This provides memory optimization by filtering failed results immediately.
        """
        # Get configuration
        mc_config = settings.get_mc_simulation_config()
        if enable_parallel is None:
            enable_parallel = mc_config['enable_parallel']
        if n_jobs is None:
            n_jobs = mc_config['n_jobs']
        
        # Create a single random number generator for all simulations
        # This ensures reproducibility of the entire set, while each simulation is unique
        base_seed = kwargs.get('random_seed')
        rng = np.random.default_rng(base_seed)
        
        # Generate all seeds upfront for reproducibility
        sim_seeds = [rng.integers(2**32 - 1) for _ in range(n_simulations)]
        
        if enable_parallel and n_simulations > 1:
            # Parallel processing using joblib
            all_results = Parallel(n_jobs=n_jobs, verbose=0)(
                delayed(self._run_single_simulation_wrapper)(seed, **kwargs)
                for seed in sim_seeds
            )
        else:
            # Sequential processing (original behavior)
            all_results = [
                self._run_single_simulation_wrapper(seed, **kwargs)
                for seed in sim_seeds
            ]
        
        # Memory optimization: Filter out None results and unpack in one pass
        # This avoids storing failed simulations and reduces memory usage
        results_timeline = []
        results_cost = []
        results_cost_per_patient = []
        results_diversity = []
        results_quality_risk = []
        results_enrollment = []
        
        for result in all_results:
            if result is not None and result[0] is not None:
                time, cost, cost_per_patient, diversity, quality_risk, enrollment = result
                results_timeline.append(time)
                results_cost.append(cost)
                results_cost_per_patient.append(cost_per_patient)
                results_diversity.append(diversity)
                results_quality_risk.append(quality_risk)
                results_enrollment.append(enrollment)
        
        return (results_timeline, results_cost, results_cost_per_patient, 
                results_diversity, results_quality_risk, results_enrollment)


def prepare_sites_dataframe(sites_data: List[Dict]) -> pd.DataFrame:
    """
    Prepare and validate sites data for simulation.
    
    Args:
        sites_data: List of dictionaries containing site information
    
    Returns:
        DataFrame ready for simulation
    """
    sites_list = []
    
    for site in sites_data:
        flat_site = {
            'id': site.get('id'),
            'name': site.get('name'),
            'country': site.get('country'),
            'region': site.get('region'),
            'enrollment_capacity': site.get('enrollment_capacity'),
            'enrollment_rate': site.get('historical_performance', {}).get('enrollment_rate'),
            'cost_per_patient': site.get('historical_performance', {}).get('cost_per_patient'),
            'deviation_rate': site.get('risk_profile', {}).get('deviation_rate', 0.15),
            'dropout_risk': site.get('risk_profile', {}).get('dropout_risk', 0.05),
            'avg_trial_duration': site.get('historical_performance', {}).get('avg_trial_duration', 18)
        }
        
        # Skip sites with missing data
        if any(v is None for v in flat_site.values()):
            print(f"Warning: Skipping site with missing data: {site.get('id')}")
            continue
        
        sites_list.append(flat_site)
    
    if not sites_list:
        raise ValueError("No valid sites data found")
    
    return pd.DataFrame(sites_list)
