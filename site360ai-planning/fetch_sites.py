import json
from backend.db.database import db_session_context
from backend.db.sqlalchemy_models import Site

def fetch_all_sites():
    """Fetches all sites from the database and prints them as JSON."""
    with db_session_context() as session:
        sites = session.query(Site).all()
        sites_data = [site.to_dict() for site in sites]
        print(json.dumps(sites_data, indent=4))

if __name__ == "__main__":
    fetch_all_sites()
