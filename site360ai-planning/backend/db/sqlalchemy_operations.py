"""
SQLAlchemy database operations for the Site360AI application.
"""
import logging
from typing import List, Dict, Any, Optional, Tuple
from sqlalchemy.orm import Session
from sqlalchemy.exc import SQLAlchemyError

from backend.site_optimisation.models.optimization import OptimizationConstraints, PortfolioCandidate
from backend.site_optimisation.models.site import Site as SiteModel
from backend.db.sqlalchemy_models import (
    OptimizationRun,
    OptimizationStrategy,
    OptimizationSite,
    Site,
    get_db_session
)

logger = logging.getLogger(__name__)

# Optimization operations

def save_optimization_run_sqlalchemy(
    session: Session,
    session_id: str,
    constraints: OptimizationConstraints,
    nsga_parameters: Dict[str, Any],
    portfolios: List[PortfolioCandidate],
    description: str = None
) -> int:
    """
    Save optimization run data using SQLAlchemy
    
    Args:
        session: SQLAlchemy session
        session_id: Unique identifier for the optimization session
        constraints: Optimization constraints used
        nsga_parameters: NSGA algorithm parameters
        portfolios: List of portfolio candidates
        description: Optional description of the run
        
    Returns:
        The ID of the created optimization run
    """
    try:
        # Create optimization run
        optimization_run = OptimizationRun(
            session_id=session_id,
            constraints=constraints.model_dump(),
            nsga_parameters=nsga_parameters,
            description=description
        )
        
        session.add(optimization_run)
        session.flush()  # Flush to get the ID
        
        # Create strategies for each portfolio
        for portfolio in portfolios:
            strategy = OptimizationStrategy(
                run_id=optimization_run.id,
                strategy_name=portfolio.name,
                weights={
                    "timeline": portfolio.scores.timeline,
                    "cost": portfolio.scores.cost,
                    "quality": portfolio.scores.quality,
                    "diversity": portfolio.scores.diversity,
                },
                color=portfolio.color,
                metrics=portfolio.metrics.model_dump(),
                scores=portfolio.scores.model_dump()
            )
            
            session.add(strategy)
            session.flush()  # Flush to get the ID
            
            # Create sites for the strategy
            for site in portfolio.sites:
                optimization_site = OptimizationSite(
                    strategy_id=strategy.id,
                    site_id=site.id
                )
                session.add(optimization_site)
        
        # Commit will happen in the session context manager
        return optimization_run.id
    
    except SQLAlchemyError as e:
        logger.error(f"Error saving optimization run: {str(e)}")
        raise


def get_optimization_runs_sqlalchemy(session: Session) -> List[Dict[str, Any]]:
    """
    Retrieve all optimization runs using SQLAlchemy
    
    Args:
        session: SQLAlchemy session
        
    Returns:
        List of optimization run data
    """
    try:
        runs = session.query(OptimizationRun).order_by(OptimizationRun.run_date.desc()).all()
        
        # Convert to dictionaries, but without the strategies to avoid large results
        result = []
        for run in runs:
            run_dict = {
                "id": run.id,
                "session_id": run.session_id,
                "run_date": run.run_date.isoformat() if run.run_date else None,
                "constraints": run.constraints,
                "nsga_parameters": run.nsga_parameters,
                "description": run.description
            }
            result.append(run_dict)
            
        return result
    
    except SQLAlchemyError as e:
        logger.error(f"Error retrieving optimization runs: {str(e)}")
        raise


def get_optimization_run_details_sqlalchemy(session: Session, run_id: int) -> Optional[Dict[str, Any]]:
    """
    Retrieve detailed information about an optimization run using SQLAlchemy
    
    Args:
        session: SQLAlchemy session
        run_id: ID of the optimization run
        
    Returns:
        Dictionary with run details including strategies and sites
    """
    try:
        run = session.query(OptimizationRun).filter(OptimizationRun.id == run_id).first()
        
        if not run:
            logger.warning(f"No optimization run found with ID {run_id}")
            return None
        
        # Convert run to dictionary with eager loaded strategies and sites
        run_dict = {
            "id": run.id,
            "session_id": run.session_id,
            "run_date": run.run_date.isoformat() if run.run_date else None,
            "constraints": run.constraints,
            "nsga_parameters": run.nsga_parameters,
            "description": run.description,
            "strategies": []
        }
        
        # Add strategies
        for strategy in run.strategies:
            strategy_dict = {
                "id": strategy.id,
                "strategy_name": strategy.strategy_name,
                "weights": strategy.weights,
                "color": strategy.color,
                "metrics": strategy.metrics,
                "scores": strategy.scores,
                "sites": []
            }
            
            # Add sites with additional information
            for optimization_site in strategy.sites:
                # Query the sites table to get full site information
                site = session.query(Site).filter(Site.id == optimization_site.site_id).first()
                
                if site:
                    site_dict = {
                        "site_id": site.id,
                        "name": site.name,
                        "country": site.country,
                        "region": site.region
                    }
                else:
                    # Site not found, use only the ID
                    site_dict = {
                        "site_id": optimization_site.site_id,
                        "name": f"Unknown site {optimization_site.site_id}",
                        "country": "Unknown",
                        "region": "Unknown"
                    }
                    
                strategy_dict["sites"].append(site_dict)
                
            run_dict["strategies"].append(strategy_dict)
            
        return run_dict
    
    except SQLAlchemyError as e:
        logger.error(f"Error retrieving optimization run details: {str(e)}")
        raise


def delete_optimization_run_sqlalchemy(session: Session, run_id: int) -> bool:
    """
    Delete an optimization run and its related data using SQLAlchemy
    
    Args:
        session: SQLAlchemy session
        run_id: ID of the optimization run to delete
        
    Returns:
        True if successful, False otherwise
    """
    try:
        run = session.query(OptimizationRun).filter(OptimizationRun.id == run_id).first()
        
        if not run:
            logger.warning(f"No optimization run found with ID {run_id} to delete")
            return False
            
        session.delete(run)
        # Commit will happen in the session context manager
        
        logger.info(f"Successfully deleted optimization run {run_id}")
        return True
    
    except SQLAlchemyError as e:
        logger.error(f"Error deleting optimization run {run_id}: {str(e)}")
        return False


# Site operations

def get_site_details_sqlalchemy(session: Session, site_id: str) -> Optional[Dict[str, Any]]:
    """
    Retrieve details for a specific site using SQLAlchemy
    
    Args:
        session: SQLAlchemy session
        site_id: The ID of the site to retrieve
        
    Returns:
        A dictionary containing the site details, or None if not found
    """
    try:
        site = session.query(Site).filter(Site.id == site_id).first()
        
        if not site:
            logger.warning(f"Site not found with ID: {site_id}")
            return None
            
        return site.to_dict()
    
    except SQLAlchemyError as e:
        logger.error(f"Error retrieving site details: {str(e)}")
        raise


def get_all_sites_sqlalchemy(session: Session) -> List[Dict[str, Any]]:
    """
    Retrieve all sites using SQLAlchemy
    
    Args:
        session: SQLAlchemy session
        
    Returns:
        A list of dictionaries containing site details
    """
    try:
        sites = session.query(Site).all()
        return [site.to_dict() for site in sites]
    
    except SQLAlchemyError as e:
        logger.error(f"Error retrieving all sites: {str(e)}")
        raise
