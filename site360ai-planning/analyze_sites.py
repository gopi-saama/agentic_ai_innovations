import json
import math
import random
from typing import List, Dict, Any

from backend.db.database import db_session_context
from backend.db.sqlalchemy_models import Site, SiteBackup, create_all_tables

MIN_DURATION = 18.0
MAX_DURATION = 36.0

def tweak_site_data(site_data: Dict[str, Any], calculated_duration: float):
    """Adjusts site's underlying data to align with the target duration range."""
    if MIN_DURATION <= calculated_duration <= MAX_DURATION:
        return # No tweaks needed

    # If duration is too low, increase time-consuming factors
    if calculated_duration < MIN_DURATION:
        site_data["historical_performance"]["time_to_first_patient"] *= 1.2
        site_data["risk_profile"]["dropout_risk"] = min(1.0, site_data["risk_profile"].get("dropout_risk", 0.3) * 1.1)
        site_data["historical_performance"]["enrollment_rate"] *= 0.9

    # If duration is too high, decrease time-consuming factors
    elif calculated_duration > MAX_DURATION:
        site_data["historical_performance"]["time_to_first_patient"] *= 0.8
        site_data["risk_profile"]["dropout_risk"] *= 0.9
        site_data["historical_performance"]["enrollment_rate"] = min(1.0, site_data["historical_performance"].get("enrollment_rate", 0.5) * 1.1)

def calculate_avg_trial_duration(site_data: Dict[str, Any]) -> float:
    """Calculates the average trial duration in months based on site metrics."""
    hist_perf = site_data.get("historical_performance", {})
    risk_prof = site_data.get("risk_profile", {})
    capabilities = site_data.get("capabilities", {})

    base_duration_months = hist_perf.get("time_to_first_patient", 180) / 30.44
    enrollment_rate = hist_perf.get("enrollment_rate", 0.5)
    enrollment_capacity = site_data.get("enrollment_capacity", 10)
    standard_cohort_size = 20

    if enrollment_rate > 0 and enrollment_capacity > 0:
        patients_per_month = enrollment_rate * enrollment_capacity
        enrollment_time_months = standard_cohort_size / patients_per_month
    else:
        enrollment_time_months = 12

    risk_factor = 1 + (risk_prof.get("dropout_risk", 0.3) + risk_prof.get("deviation_rate", 0.3)) / 2
    cap_scores = [v for v in capabilities.values() if isinstance(v, (int, float))]
    avg_capability = sum(cap_scores) / len(cap_scores) if cap_scores else 0.5
    capability_factor = 1.5 - avg_capability # Higher capability reduces duration

    # Refined calculation with scaling to ensure better distribution in the 18-36 month range.
    base_offset = 12  # Start with a higher base to avoid clamping at 18.
    scaling_factor = 1.5 # Scale the impact of site-specific factors.

    core_duration = base_duration_months + enrollment_time_months
    # The core duration is small, so we add an offset and scale the factors.
    adjusted_duration = base_offset + (core_duration * risk_factor * capability_factor * scaling_factor)

    # Final clamping to ensure the value is within the desired range
    final_duration = max(MIN_DURATION, min(MAX_DURATION, adjusted_duration))
    
    return round(final_duration, 1)

def save_analyzed_sites(sites_data: List[Dict[str, Any]]):
    """Saves the analyzed site data to the new 'sites' table."""
    with db_session_context() as session:
        # Clear the table before inserting new data
        session.query(Site).delete()
        
        for site_data in sites_data:
            new_site = Site(**site_data)
            session.add(new_site)
        
        session.commit()

def analyze_sites():
    """Fetches sites from backup, tweaks data, adds avg_trial_duration, and saves to the new sites table."""
    create_all_tables()  # Ensure the new 'sites' table is created
    
    with db_session_context() as session:
        sites_backup = session.query(SiteBackup).all()
        sites_data = [site.to_dict() for site in sites_backup]

    for site in sites_data:
        prelim_duration = calculate_avg_trial_duration(site)
        tweak_site_data(site, prelim_duration)
        site["avg_trial_duration"] = calculate_avg_trial_duration(site)

    save_analyzed_sites(sites_data)
    print("Analyzed site data has been saved to the 'sites' table.")

if __name__ == "__main__":
    analyze_sites()
