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
        weights=OptimizationWeights(timeline=4.25, cost=1.46, quality=1.32, diversity=1.33),
        color="#3b82f6",
    ),
    Strategy(
        name="Cost-Optimized",
        weights=OptimizationWeights(timeline=1.27, cost=4.96, quality=0.95, diversity=3.80),
        color="#10b981",
    ),
    Strategy(
        name="Quality-Focused",
        weights=OptimizationWeights(timeline=1.87, cost=0.94, quality=3.58, diversity=2.48),
        color="#f59e0b",
    ),
    Strategy(
        name="Diversity-Maximized",
        weights=OptimizationWeights(timeline=1.20, cost=1.20, quality=0.76, diversity=4.40),
        color="#8b5cf6",
    ),
    Strategy(
        name="Balanced",
        weights=OptimizationWeights(timeline=4.82, cost=2.05, quality=2.14, diversity=0.55),
        color="#6b7280",
    ),
    Strategy(
        name="Hybrid-Speed-Quality",
        weights=OptimizationWeights(timeline=2.19, cost=4.78, quality=3.79, diversity=3.19),
        color="#ef4444",
    ),
    Strategy(
        name="Hybrid-Cost-Diversity",
        weights=OptimizationWeights(timeline=1.22, cost=2.04, quality=0.53, diversity=3.89),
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
