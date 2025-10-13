from typing import Dict, List, Optional
from dataclasses import dataclass, field

from backend.site_optimisation.models.base import AliasModel
from backend.site_optimisation.models.site import Site


class OptimizationConstraints(AliasModel):
    """Constraints for portfolio optimization."""
    max_cost_per_patient: Optional[float] = None
    max_timeline_months: Optional[float] = None
    min_diversity_score: Optional[float] = None
    max_quality_risk_percentile: Optional[float] = None
    target_enrollment: Optional[int] = None
    region_requirements: Optional[Dict[str, int]] = None
    required_countries: Optional[List[str]] = None
    required_regions: Optional[List[str]] = None


class OptimizationWeights(AliasModel):
    """Weights for different optimization objectives."""
    timeline: float = 1.0
    cost: float = 1.0
    quality: float = 1.0
    diversity: float = 1.0


class PortfolioScores(AliasModel):
    """Scores for a portfolio candidate."""
    timeline: float
    cost: float
    quality: float
    diversity: float
    composite: float


class PortfolioMetrics(AliasModel):
    """Metrics for a portfolio candidate."""
    projected_lpi: float
    cost_per_patient: float
    diversity_index: float
    risk_profile: float
    enrollment_capacity: int


class PortfolioCandidate(AliasModel):
    """Portfolio candidate representing a collection of sites."""
    id: str
    name: str
    sites: List[Site]
    scores: PortfolioScores
    metrics: PortfolioMetrics
    color: Optional[str] = None


# The Chromosome class is used for internal algorithmic state and does not need
# Pydantic's validation. A simple dataclass is sufficient and efficient here.
@dataclass
class Chromosome:
    """Chromosome for genetic algorithm optimization.
    
    Represents a potential solution in the NSGA-II genetic algorithm.
    """
    site_indices: List[int]
    fitness: float = 0.0
    objectives: Dict[str, float] = field(default_factory=lambda: {"timeline": 0, "cost": 0, "quality": 0, "diversity": 0})
    constraint_violations: int = 0
    rank: int = 0  # Non-domination rank (used in NSGA-II)
    crowding_distance: float = 0.0
