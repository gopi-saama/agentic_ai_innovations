from typing import List, Dict, Any, Optional, Union
import logging
import asyncio

from backend.site_optimisation.models.optimization import OptimizationConstraints, PortfolioCandidate
from backend.utils.db import load_sites_from_db
from backend.site_optimisation.core.portfolio_service import run_optimizations

# Configure logger
logger = logging.getLogger(__name__)


async def optimize_portfolios(constraints_data: Dict[str, Any]) -> List[Dict[str, Any]]:
    """
    API function to run portfolio optimization with given constraints.
    
    Args:
        constraints_data: Dictionary containing optimization constraints
        
    Returns:
        List of optimized portfolios in JSON-serializable format
        
    Raises:
        ValueError: If constraints are invalid
        Exception: For other errors during optimization
    """
    try:
        logger.info(f"Starting optimization with constraints: {constraints_data}")
        
        # Create OptimizationConstraints from input data with validation
        constraints = OptimizationConstraints(
            max_cost_per_patient=constraints_data.get('max_cost_per_patient', 55000),
            max_timeline_months=constraints_data.get('max_timeline_months', 28),
            min_diversity_score=constraints_data.get('min_diversity_score', 0.15),
            max_quality_risk_percentile=constraints_data.get('max_quality_risk_percentile', 25),
            target_enrollment=constraints_data.get('target_enrollment', 590),
            required_countries=constraints_data.get('required_countries'),
            required_regions=constraints_data.get('required_regions')
        )
        
        # Validate constraints
        _validate_constraints(constraints)
        
        # Load sites
        logger.info("Loading sites from database")
        sites = load_sites_from_db()
        if not sites:
            logger.error("No sites found in the database")
            raise ValueError("No sites available for optimization")
            
        logger.info(f"Loaded {len(sites)} sites for optimization")
        
        # Run optimizations
        logger.info("Starting optimization algorithm")
        result = await run_optimizations(sites, constraints)
        
        if not result:
            logger.warning("Optimization returned no valid portfolios")
            return []
            
        # Convert results to JSON-serializable format
        logger.info(f"Optimization complete. Found {len(result)} portfolios")
        portfolios = [format_portfolio_for_api(portfolio) for portfolio in result]
        
        return portfolios
        
    except ValueError as e:
        logger.error(f"Validation error in optimization: {str(e)}")
        raise
    except Exception as e:
        logger.error(f"Unexpected error during optimization: {str(e)}", exc_info=True)
        raise


def _validate_constraints(constraints: OptimizationConstraints) -> None:
    """Validate optimization constraints."""
    if constraints.max_cost_per_patient and constraints.max_cost_per_patient <= 0:
        raise ValueError("Maximum cost per patient must be greater than zero")
        
    if constraints.max_timeline_months and constraints.max_timeline_months <= 0:
        raise ValueError("Maximum timeline months must be greater than zero")
        
    if constraints.min_diversity_score and (constraints.min_diversity_score < 0 or constraints.min_diversity_score > 1):
        raise ValueError("Minimum diversity score must be between 0 and 1")
        
    if constraints.max_quality_risk_percentile and (constraints.max_quality_risk_percentile < 0 or constraints.max_quality_risk_percentile > 100):
        raise ValueError("Maximum quality risk percentile must be between 0 and 100")
        
    if constraints.target_enrollment and constraints.target_enrollment <= 0:
        raise ValueError("Target enrollment must be greater than zero")
        
    logger.info("Optimization constraints validation passed")


def format_portfolio_for_api(portfolio: PortfolioCandidate) -> Dict[str, Any]:
    """
    Format a portfolio candidate for API response.
    """
    return {
        'id': portfolio.id,
        'name': portfolio.name,
        'color': portfolio.color,
        'metrics': {
            'projected_lpi': portfolio.metrics.projected_lpi,
            'cost_per_patient': portfolio.metrics.cost_per_patient,
            'diversity_index': portfolio.metrics.diversity_index,
            'risk_profile': portfolio.metrics.risk_profile,
            'enrollment_capacity': portfolio.metrics.enrollment_capacity
        },
        'scores': {
            'timeline': portfolio.scores.timeline,
            'cost': portfolio.scores.cost,
            'quality': portfolio.scores.quality,
            'diversity': portfolio.scores.diversity,
            'composite': portfolio.scores.composite
        },
        'sites': [
            {
                'id': site.id,
                'name': site.name,
                'country': site.country,
                'region': site.region,
                'enrollment_capacity': site.enrollment_capacity,
                'coordinates': site.coordinates if site.coordinates else {
                    # If site doesn't have coordinates, this will be handled by the frontend
                    'latitude': 0,
                    'longitude': 0
                }
            }
            for site in portfolio.sites
        ]
    }
