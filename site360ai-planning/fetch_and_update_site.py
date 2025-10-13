#!/usr/bin/env python3
"""
Simple use-and-throw script to fetch a single site from the database
and replace the example JSON in MC_SIMULATION_ARCHITECTURE.md
"""

import json
from backend.db.sqlalchemy_models import Site, create_db_session_factory

def fetch_single_site():
    """Fetch a single site from the database."""
    session_factory = create_db_session_factory()
    session = session_factory()
    
    try:
        # Fetch first site from database
        site = session.query(Site).first()
        
        if not site:
            print("No sites found in the database!")
            return None
        
        # Convert to dict - return exact raw data from database
        site_dict = site.to_dict()
        
        return site_dict
        
    finally:
        session.close()


def update_markdown_file(site_data):
    """Update the markdown file with the fetched site data."""
    md_file = "/Users/gopinathbalu/Workspace/Office/site360ai-planning/backend/site_optimisation/mc_simulation/MC_SIMULATION_ARCHITECTURE.md"
    
    # Read the current file
    with open(md_file, 'r') as f:
        lines = f.readlines()
    
    # Find the start and end lines (67-80, but 0-indexed so 66-79)
    start_line = 66  # Line 67 in 1-indexed
    end_line = 79    # Line 80 in 1-indexed
    
    # Format the new JSON block with proper indentation
    new_json_block = json.dumps(site_data, indent=2) + "\n"
    
    # Replace the content
    new_lines = lines[:start_line] + [new_json_block] + lines[end_line + 1:]
    
    # Write back to file
    with open(md_file, 'w') as f:
        f.writelines(new_lines)
    
    print(f"✅ Successfully updated {md_file}")
    print(f"📍 Replaced site data with: {site_data['name']} (ID: {site_data['id']})")


if __name__ == "__main__":
    print("🔍 Fetching site from database...")
    site_data = fetch_single_site()
    
    if site_data:
        print(f"✅ Fetched site: {site_data['name']}")
        print(f"📝 Updating markdown file...")
        update_markdown_file(site_data)
        print(f"\n📊 Site data:")
        print(json.dumps(site_data, indent=2))
    else:
        print("❌ Failed to fetch site data")
