from typing import List
from backend.site_optimisation.models.site import Site


def load_sites_from_db() -> List[Site]:
    """
    Loads a list of sites from the PostgreSQL database and validates them using the Site model.
    """
    from backend.db.connection import get_db_connection
    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute("SELECT * FROM sites")
    rows = cur.fetchall()
    
    # Get column names from cursor description
    colnames = [desc[0] for desc in cur.description]
    
    cur.close()
    conn.close()
    
    sites_data = [dict(zip(colnames, row)) for row in rows]
    
    # Pydantic will automatically validate the data and handle aliasing
    sites = [Site.model_validate(site_data) for site_data in sites_data]
    return sites
