from typing import Dict, Optional, Any

from backend.site_optimisation.models.base import AliasModel


class Site(AliasModel):
    """Site data model for clinical trial sites."""
    id: str
    name: str
    country: str
    region: str
    enrollment_capacity: Optional[int] = None
    historical_performance: Optional[Dict[str, Any]] = None
    capabilities: Optional[Dict[str, Any]] = None
    risk_profile: Optional[Dict[str, Any]] = None
    coordinates: Optional[Dict[str, Any]] = None
