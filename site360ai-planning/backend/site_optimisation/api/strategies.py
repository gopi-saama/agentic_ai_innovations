from typing import List, Dict, Any, Optional
import logging

from backend.site_optimisation.core.strategies import get_all_strategies, get_strategy_by_name

# Configure logger
logger = logging.getLogger(__name__)


def get_strategies() -> List[Dict[str, Any]]:
    """
    API function to retrieve all optimization strategies.
    
    Returns:
        List of strategies in JSON-serializable format
        
    Raises:
        Exception: If there's an error retrieving strategies
    """
    try:
        logger.info("Retrieving all optimization strategies")
        strategies = get_all_strategies()
        
        if not strategies:
            logger.warning("No strategies found")
            return []
            
        logger.info(f"Retrieved {len(strategies)} optimization strategies")
        
        return [
            {
                'name': strategy.name,
                'weights': {
                    'timeline': strategy.weights.timeline,
                    'cost': strategy.weights.cost,
                    'quality': strategy.weights.quality,
                    'diversity': strategy.weights.diversity
                },
                'color': strategy.color
            }
            for strategy in strategies
        ]
    except Exception as e:
        logger.error(f"Error retrieving optimization strategies: {str(e)}", exc_info=True)
        raise


def get_strategy(name: str) -> Dict[str, Any]:
    """
    API function to retrieve a specific strategy by name.
    
    Args:
        name: The name of the strategy to retrieve
        
    Returns:
        Strategy details in JSON-serializable format
        
    Raises:
        ValueError: If the strategy is not found
        Exception: For other errors
    """
    try:
        if not name or not isinstance(name, str):
            raise ValueError("Invalid strategy name provided")
            
        logger.info(f"Retrieving strategy with name: {name}")
        strategy = get_strategy_by_name(name)
        
        if not strategy:
            logger.warning(f"Strategy with name '{name}' not found")
            raise ValueError(f"Strategy with name '{name}' not found")
        
        logger.info(f"Successfully retrieved strategy: {name}")
        
        return {
            'name': strategy.name,
            'weights': {
                'timeline': strategy.weights.timeline,
                'cost': strategy.weights.cost,
                'quality': strategy.weights.quality,
                'diversity': strategy.weights.diversity
            },
            'color': strategy.color
        }
    except ValueError:
        # Re-raise ValueError for not found errors
        raise
    except Exception as e:
        logger.error(f"Error retrieving strategy '{name}': {str(e)}", exc_info=True)
        raise
