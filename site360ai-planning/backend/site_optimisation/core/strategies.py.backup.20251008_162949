from typing import Dict, List, Optional

from backend.site_optimisation.models.optimization import OptimizationWeights
from backend.site_optimisation.models.base import AliasModel


class Strategy(AliasModel):
    """Defines the structure for an optimization strategy."""
    name: str
    weights: OptimizationWeights
    color: str


_STRATEGIES_LIST: List[Strategy] = [
    Strategy(
        name="Speed-Optimized",
        weights=OptimizationWeights(timeline=3, cost=1, quality=1, diversity=1),
        color="#3b82f6",
    ),
    Strategy(
        name="Cost-Optimized",
        weights=OptimizationWeights(timeline=1, cost=3, quality=1, diversity=1),
        color="#10b981",
    ),
    Strategy(
        name="Quality-Focused",
        weights=OptimizationWeights(timeline=1, cost=1, quality=3, diversity=1),
        color="#f59e0b",
    ),
    Strategy(
        name="Diversity-Maximized",
        weights=OptimizationWeights(timeline=1, cost=1, quality=1, diversity=3),
        color="#8b5cf6",
    ),
    Strategy(
        name="Balanced",
        weights=OptimizationWeights(timeline=1, cost=1, quality=1, diversity=1),
        color="#6b7280",
    ),
    Strategy(
        name="Hybrid-Speed-Quality",
        weights=OptimizationWeights(timeline=2.5, cost=0.5, quality=2.5, diversity=1),
        color="#ef4444",
    ),
    Strategy(
        name="Hybrid-Cost-Diversity",
        weights=OptimizationWeights(timeline=0.5, cost=2.5, quality=1, diversity=2.5),
        color="#06b6d4",
    ),
]

# efficient O(1) lookup of strategies by name.
STRATEGIES: Dict[str, Strategy] = {s.name: s for s in _STRATEGIES_LIST}


def get_strategy_by_name(name: str) -> Optional[Strategy]:
    """Efficiently retrieves a strategy by its name."""
    return STRATEGIES.get(name)


def get_all_strategies() -> List[Strategy]:
    """Returns the full list of available strategies."""
    return _STRATEGIES_LIST
