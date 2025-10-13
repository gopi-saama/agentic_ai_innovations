from typing import List, Optional
import logging

from backend.site_optimisation.models.site import Site
# Import directly to avoid circular imports
from backend.utils.db import load_sites_from_db

# Configure logger
logger = logging.getLogger(__name__)


def get_sites() -> List[Site]:
    """
    API function to retrieve all sites from the database.
    
    Returns:
        List of Site objects
        
    Raises:
        Exception: If there's an error retrieving sites
    """
    try:
        logger.info("Retrieving all sites from database")
        sites = load_sites_from_db()
        
        if not sites:
            logger.warning("No sites found in database")
            return []
            
        logger.info(f"Successfully retrieved {len(sites)} sites")
        return sites
    except Exception as e:
        logger.error(f"Error retrieving sites: {str(e)}", exc_info=True)
        raise


def get_site_by_id(site_id: str) -> Site:
    """
    API function to retrieve a specific site by its ID.
    
    Args:
        site_id: The ID of the site to retrieve
        
    Returns:
        Site object with the matching ID
        
    Raises:
        ValueError: If the site is not found
        Exception: For other errors
    """
    try:
        if not site_id or not isinstance(site_id, str):
            raise ValueError("Invalid site ID provided")
            
        logger.info(f"Retrieving site with ID: {site_id}")
        sites = load_sites_from_db()
        
        if not sites:
            logger.warning("No sites found in database")
            raise ValueError(f"Site with ID {site_id} not found")
        
        for site in sites:
            if site.id == site_id:
                logger.info(f"Successfully retrieved site: {site.name} (ID: {site_id})")
                return site
                
        logger.warning(f"Site with ID '{site_id}' not found")
        raise ValueError(f"Site with ID {site_id} not found")
    except ValueError:
        # Re-raise ValueError for not found errors
        raise
    except Exception as e:
        logger.error(f"Error retrieving site with ID '{site_id}': {str(e)}", exc_info=True)
        raise
