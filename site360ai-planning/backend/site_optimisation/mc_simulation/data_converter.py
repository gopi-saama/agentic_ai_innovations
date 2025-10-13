"""
Data converter for transforming optimization strategy data to MC simulation format.

This module bridges the gap between optimization strategy results and Monte Carlo
simulation requirements.
"""

import logging
from typing import List, Dict, Any
import pandas as pd

logger = logging.getLogger(__name__)


def convert_strategy_sites_to_simulation_format(
    strategy_sites: List[Dict[str, Any]]
) -> pd.DataFrame:
    """
    Convert optimization strategy sites to MC simulation DataFrame format.
    
    Args:
        strategy_sites: List of site dictionaries from optimization strategy
        
    Returns:
        DataFrame ready for MC simulation
        
    Raises:
        ValueError: If required fields are missing or invalid
    """
    sites_list = []
    
    for site in strategy_sites:
        # Extract historical performance
        hist_perf = site.get('historical_performance', {})
        risk_prof = site.get('risk_profile', {})
        
        # Convert enrollment_rate to monthly probability (0-1)
        # Database stores enrollment_rate as MONTHLY values:
        # - If > 1.0: patients per month (e.g., 3.5 patients/month)
        # - If ≤ 1.0: monthly enrollment probability (e.g., 0.7 = 70% of capacity/month)
        enrollment_rate = hist_perf.get('enrollment_rate', 0)
        enrollment_capacity = site.get('enrollment_capacity', 1)
        
        if enrollment_rate > 1:
            # Format: patients/month (e.g., 3.5 patients/month)
            # Convert to probability based on capacity
            enrollment_probability = min(enrollment_rate / enrollment_capacity, 1.0) if enrollment_capacity > 0 else 0.05
            logger.debug(f"Converted {enrollment_rate:.2f} patients/month to probability: {enrollment_probability:.4f}")
        else:
            # Format: Already a monthly probability (0-1)
            # Use as-is
            enrollment_probability = enrollment_rate
            if enrollment_probability > 0:
                logger.debug(f"Using monthly enrollment probability: {enrollment_probability:.4f}")
        
        # Calculate cost_per_patient if not present
        cost_per_patient = hist_perf.get('cost_per_patient')
        if cost_per_patient is None:
            # Estimate based on region or use default
            region_cost_map = {
                'North America': 6000,
                'Europe': 5500,
                'Asia': 4000,
                'South America': 4500,
                'Africa': 3500,
                'Middle East': 5000,
                'Oceania': 5800
            }
            cost_per_patient = region_cost_map.get(site.get('region', ''), 5000)
        
        # Calculate dropout_risk from risk_profile
        dropout_risk = risk_prof.get('dropout_risk')
        if dropout_risk is None:
            # Estimate from operational_risk or use default
            operational_risk = risk_prof.get('operational_risk', 0.1)
            dropout_risk = operational_risk * 1.5  # Rough approximation
        
        flat_site = {
            'id': site.get('id'),
            'name': site.get('name'),
            'country': site.get('country'),
            'region': site.get('region'),
            'enrollment_capacity': enrollment_capacity,
            'enrollment_rate': enrollment_probability,
            'cost_per_patient': cost_per_patient,
            'dropout_risk': min(dropout_risk, 0.95),  # Cap at 95%
            'deviation_rate': risk_prof.get('deviation_rate', 0.15),
            'avg_trial_duration': hist_perf.get('avg_trial_duration', 18)
        }
        
        # Validate required fields
        if any(v is None for k, v in flat_site.items() if k != 'id'):
            logger.warning(f"Skipping site with missing data: {site.get('id', 'unknown')}")
            continue
        
        # Ensure numeric fields are valid
        try:
            flat_site['enrollment_capacity'] = int(flat_site['enrollment_capacity'])
            flat_site['enrollment_rate'] = float(flat_site['enrollment_rate'])
            flat_site['cost_per_patient'] = float(flat_site['cost_per_patient'])
            flat_site['dropout_risk'] = float(flat_site['dropout_risk'])
        except (ValueError, TypeError) as e:
            logger.warning(f"Invalid numeric data for site {flat_site.get('id')}: {e}")
            continue
        
        sites_list.append(flat_site)
    
    if not sites_list:
        raise ValueError("No valid sites found after conversion")
    
    df = pd.DataFrame(sites_list)
    logger.info(f"Converted {len(df)} sites to simulation format")
    
    return df


def get_simulation_parameters_from_strategy(
    strategy: Dict[str, Any],
    run_constraints: Dict[str, Any]
) -> Dict[str, Any]:
    """
    Extract simulation parameters from optimization strategy and run constraints.
    
    Args:
        strategy: Strategy dictionary with weights, metrics, etc.
        run_constraints: Optimization run constraints
        
    Returns:
        Dictionary with simulation parameters
    """
    constraints = run_constraints or {}
    
    # Extract target enrollment
    patients_target = constraints.get('target_enrollment', 600)
    
    # Get metrics from strategy
    metrics = strategy.get('metrics', {})
    
    params = {
        'patients_target': patients_target,
        'n_simulations': 1000,  # Default
        'max_months': 120,  # Default 10 years
        'strategy_name': strategy.get('strategy_name', 'Unknown'),
        'estimated_timeline': metrics.get('projected_lpi', None),
        'estimated_cost_per_patient': metrics.get('cost_per_patient', None),
        'diversity_index': metrics.get('diversity_index', None),
        'risk_profile': metrics.get('risk_profile', None)
    }
    
    return params


def prepare_strategy_for_simulation(
    strategy_data: Dict[str, Any],
    run_constraints: Dict[str, Any] = None
) -> tuple[pd.DataFrame, Dict[str, Any]]:
    """
    Prepare optimization strategy data for MC simulation.
    
    Args:
        strategy_data: Complete strategy data including sites
        run_constraints: Optional optimization run constraints
        
    Returns:
        Tuple of (sites_dataframe, simulation_parameters)
    """
    # Extract sites from strategy
    sites = strategy_data.get('sites', [])
    if not sites:
        raise ValueError("Strategy has no sites")
    
    # Convert sites to simulation format
    sites_df = convert_strategy_sites_to_simulation_format(sites)
    
    # Get simulation parameters
    sim_params = get_simulation_parameters_from_strategy(
        strategy_data,
        run_constraints or {}
    )
    
    logger.info(
        f"Prepared strategy '{sim_params['strategy_name']}' "
        f"with {len(sites_df)} sites for simulation"
    )
    
    return sites_df, sim_params


def validate_simulation_data(sites_df: pd.DataFrame) -> bool:
    """
    Validate that the simulation data meets requirements.
    
    Args:
        sites_df: DataFrame with site data
        
    Returns:
        True if valid
        
    Raises:
        ValueError: If validation fails
    """
    required_columns = [
        'id', 'name', 'country', 'region',
        'enrollment_capacity', 'enrollment_rate',
        'cost_per_patient', 'dropout_risk',
        'deviation_rate', 'avg_trial_duration'
    ]
    
    missing_cols = set(required_columns) - set(sites_df.columns)
    if missing_cols:
        raise ValueError(f"Missing required columns: {missing_cols}")
    
    if len(sites_df) == 0:
        raise ValueError("No sites in DataFrame")
    
    # Validate value ranges
    if (sites_df['enrollment_rate'] < 0).any() or (sites_df['enrollment_rate'] > 1).any():
        raise ValueError("enrollment_rate must be between 0 and 1")
    
    if (sites_df['dropout_risk'] < 0).any() or (sites_df['dropout_risk'] > 1).any():
        raise ValueError("dropout_risk must be between 0 and 1")
    
    if (sites_df['enrollment_capacity'] <= 0).any():
        raise ValueError("enrollment_capacity must be positive")
    
    if (sites_df['cost_per_patient'] <= 0).any():
        raise ValueError("cost_per_patient must be positive")
    
    logger.info(f"Validation passed for {len(sites_df)} sites")
    return True
