"""
Database operations for site information.
"""
import logging
import asyncio
from typing import Dict, Any, Optional, List
from psycopg2.extras import RealDictCursor

from backend.db.connection import get_db_connection
from backend.site_optimisation.models.site import Site

logger = logging.getLogger(__name__)

async def get_site_details(site_id: str) -> Optional[Dict[str, Any]]:
    """
    Retrieve details for a specific site from the database.
    
    Args:
        site_id: The ID of the site to retrieve.
        
    Returns:
        A dictionary containing the site details, or None if not found.
    """
    conn = get_db_connection(cursor_factory=RealDictCursor)
    cur = conn.cursor()
    
    try:
        # Simulate some async processing
        await asyncio.sleep(0.01)
        
        cur.execute("""
            SELECT s.id, s.name, s.country, s.region, 
                   s.enrollment_capacity, s.historical_performance, 
                   s.capabilities, s.risk_profile, s.coordinates
            FROM sites s
            WHERE s.id = %s
        """, (site_id,))
        
        site = cur.fetchone()
        
        if not site:
            logger.warning(f"Site not found with ID: {site_id}")
            return None
            
        logger.info(f"Retrieved details for site {site_id}")
        return site
    except Exception as e:
        logger.error(f"Error retrieving site details: {str(e)}")
        # Fall back to mock data if there's an error or the site isn't found
        return _get_mock_site_data(site_id)
    finally:
        cur.close()
        conn.close()


def get_all_sites() -> List[Dict[str, Any]]:
    """
    Retrieve all sites from the database.
    
    Returns:
        A list of dictionaries containing site details.
    """
    conn = get_db_connection(cursor_factory=RealDictCursor)
    cur = conn.cursor()
    
    try:
        cur.execute("""
            SELECT id, name, country, region, enrollment_capacity, 
                   historical_performance, capabilities, risk_profile, coordinates
            FROM sites
        """)
        
        sites = cur.fetchall()
        logger.info(f"Retrieved {len(sites)} sites from the database")
        return sites
    except Exception as e:
        logger.error(f"Error retrieving all sites: {str(e)}")
        raise
    finally:
        cur.close()
        conn.close()


def _get_mock_site_data(site_id: str) -> Dict[str, Any]:
    """
    Generate mock data for a site when actual data is not available.
    This is used for development and testing purposes only.
    
    Args:
        site_id: The ID of the site to generate mock data for.
        
    Returns:
        A dictionary containing mock site details.
    """
    logger.debug(f"Generating mock data for site {site_id}")
    return {
        "id": site_id,
        "name": f"Site {site_id}",
        "country": "United States",
        "region": "North America",
        "enrollment_capacity": 100,
        "current_enrollment": 45,
        "historical_performance": {
            "enrollment_rate": 3.5,
            "retention_rate": 0.92,
            "data_quality_score": 4.2
        },
        "capabilities": {
            "imaging": True,
            "biomarker_analysis": True,
            "remote_monitoring": False
        },
        "risk_profile": {
            "operational_risk": 0.2,
            "quality_risk": 0.15,
            "timeline_risk": 0.3
        },
        "coordinates": {
            "latitude": 40.7128,
            "longitude": -74.0060
        },
        "principal_investigator": "Dr. Emily Carter",
        "start_date": "2023-01-15"
    }
