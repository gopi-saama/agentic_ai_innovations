"""
Utility to automatically update strategies.py with optimized weights.

This module provides functionality to safely update the strategy weights
in the strategies.py file based on optimization results.
"""

import re
import logging
from pathlib import Path
from typing import List, Dict
from datetime import datetime

from backend.site_optimisation.experiments.weight_optimizer import OptimizationResult


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def update_strategies_file(
    results: List[OptimizationResult],
    strategies_file_path: str = None,
    create_backup: bool = True
) -> bool:
    """
    Update strategies.py file with optimized weights.
    
    Args:
        results: List of optimization results with best weights
        strategies_file_path: Path to strategies.py (default: auto-detect)
        create_backup: Whether to create a backup before updating
        
    Returns:
        bool: True if update was successful, False otherwise
    """
    try:
        # Auto-detect strategies.py path if not provided
        if strategies_file_path is None:
            current_dir = Path(__file__).parent.parent
            strategies_file_path = current_dir / "core" / "strategies.py"
        else:
            strategies_file_path = Path(strategies_file_path)
        
        if not strategies_file_path.exists():
            logger.error(f"Strategies file not found: {strategies_file_path}")
            return False
        
        # Read current file content
        logger.info(f"Reading strategies file: {strategies_file_path}")
        with open(strategies_file_path, 'r') as f:
            content = f.read()
        
        # Create backup if requested
        if create_backup:
            backup_path = strategies_file_path.with_suffix(f'.py.backup.{datetime.now().strftime("%Y%m%d_%H%M%S")}')
            logger.info(f"Creating backup: {backup_path}")
            with open(backup_path, 'w') as f:
                f.write(content)
        
        # Update weights for each strategy
        updated_content = content
        for result in results:
            logger.info(f"Updating weights for: {result.strategy_name}")
            updated_content = _update_strategy_weights(
                updated_content,
                result.strategy_name,
                result.best_weights
            )
        
        # Write updated content back to file
        logger.info(f"Writing updated strategies to: {strategies_file_path}")
        with open(strategies_file_path, 'w') as f:
            f.write(updated_content)
        
        logger.info("✅ Successfully updated strategies.py with optimized weights!")
        return True
        
    except Exception as e:
        logger.error(f"Error updating strategies file: {e}", exc_info=True)
        return False


def _update_strategy_weights(
    content: str,
    strategy_name: str,
    weights: Dict[str, float]
) -> str:
    """
    Update weights for a specific strategy in the file content.
    
    Args:
        content: Current file content
        strategy_name: Name of the strategy to update
        weights: New weight values
        
    Returns:
        str: Updated content
    """
    # Pattern to match a Strategy block for the given strategy name
    # This will match the entire Strategy(...) block
    pattern = rf'(Strategy\s*\(\s*name="{re.escape(strategy_name)}",\s*weights=OptimizationWeights\()([^)]+)(\)[^)]*\))'
    
    def replacement(match):
        prefix = match.group(1)  # Strategy(name="...", weights=OptimizationWeights(
        old_weights = match.group(2)  # timeline=X, cost=Y, ...
        suffix = match.group(3)  # ), color="...")
        
        # Build new weights string with rounded values
        new_weights = (
            f"timeline={weights['timeline']:.2f}, "
            f"cost={weights['cost']:.2f}, "
            f"quality={weights['quality']:.2f}, "
            f"diversity={weights['diversity']:.2f}"
        )
        
        return f"{prefix}{new_weights}{suffix}"
    
    # Perform the replacement
    updated_content = re.sub(pattern, replacement, content, count=1)
    
    if updated_content == content:
        logger.warning(f"No match found for strategy: {strategy_name}")
    
    return updated_content


def generate_update_summary(results: List[OptimizationResult]) -> str:
    """
    Generate a summary of weight updates.
    
    Args:
        results: List of optimization results
        
    Returns:
        str: Formatted summary
    """
    lines = [
        "="*80,
        "STRATEGY WEIGHTS UPDATE SUMMARY",
        "="*80,
        ""
    ]
    
    for result in results:
        lines.append(f"{result.strategy_name}:")
        lines.append(f"  Old: timeline={result.baseline_weights['timeline']:.2f}, "
                    f"cost={result.baseline_weights['cost']:.2f}, "
                    f"quality={result.baseline_weights['quality']:.2f}, "
                    f"diversity={result.baseline_weights['diversity']:.2f}")
        lines.append(f"  New: timeline={result.best_weights['timeline']:.2f}, "
                    f"cost={result.best_weights['cost']:.2f}, "
                    f"quality={result.best_weights['quality']:.2f}, "
                    f"diversity={result.best_weights['diversity']:.2f}")
        lines.append(f"  Improvement: {result.improvement_percentage:+.2f}%")
        lines.append("")
    
    lines.append("="*80)
    
    return "\n".join(lines)


if __name__ == "__main__":
    # Test pattern matching
    test_content = """
    Strategy(
        name="Speed-Optimized",
        weights=OptimizationWeights(timeline=3, cost=1, quality=1, diversity=1),
        color="#3b82f6",
    ),
    """
    
    test_weights = {'timeline': 4.25, 'cost': 1.46, 'quality': 1.32, 'diversity': 1.33}
    
    updated = _update_strategy_weights(test_content, "Speed-Optimized", test_weights)
    print("Original:")
    print(test_content)
    print("\nUpdated:")
    print(updated)
