"""
Utility functions for Monte Carlo simulations.

This module provides visualization and helper functions for simulation results.
"""

import numpy as np
import matplotlib.pyplot as plt
from typing import List, Optional, Dict
import io
import base64


def plot_results(
    results: List[float],
    title: str,
    xlabel: str,
    baseline_median: Optional[float] = None,
    save_path: Optional[str] = None,
    return_base64: bool = False
) -> Optional[str]:
    """
    Plot histogram of simulation results.
    
    Args:
        results: List of simulation results to plot
        title: Plot title
        xlabel: X-axis label
        baseline_median: Optional baseline median to show as reference
        save_path: Optional path to save the plot
        return_base64: If True, return base64-encoded image string
    
    Returns:
        Base64-encoded image string if return_base64=True, else None
    """
    if not results:
        print(f"Cannot generate plot for '{title}' as there are no successful simulations.")
        return None
    
    plt.figure(figsize=(10, 5))
    plt.hist(results, bins=50, alpha=0.7, edgecolor='black', color='steelblue')
    
    median_val = np.median(results)
    plt.axvline(
        median_val,
        color='red',
        linestyle='--',
        linewidth=2,
        label=f'Median: {median_val:.2f}'
    )
    
    if baseline_median:
        plt.axvline(
            baseline_median,
            color='black',
            linestyle='-',
            linewidth=2,
            label=f'Baseline Median: {baseline_median:.2f}'
        )
    
    plt.title(title, fontsize=14, fontweight='bold')
    plt.xlabel(xlabel, fontsize=12)
    plt.ylabel('Frequency (out of simulations)', fontsize=12)
    plt.legend()
    plt.grid(axis='y', alpha=0.3)
    plt.tight_layout()
    
    # Save or convert to base64
    if save_path:
        plt.savefig(save_path, dpi=150, bbox_inches='tight')
        print(f"Generated plot: {save_path}")
    
    if return_base64:
        buffer = io.BytesIO()
        plt.savefig(buffer, format='png', dpi=150, bbox_inches='tight')
        buffer.seek(0)
        image_base64 = base64.b64encode(buffer.read()).decode('utf-8')
        plt.close()
        return image_base64
    
    plt.close()
    return None


def plot_comparison(
    results_dict: Dict[str, List[float]],
    title: str,
    xlabel: str,
    save_path: Optional[str] = None
) -> None:
    """
    Plot comparison of multiple scenarios.
    
    Args:
        results_dict: Dict mapping scenario names to result lists
        title: Plot title
        xlabel: X-axis label
        save_path: Optional path to save the plot
    """
    fig, axes = plt.subplots(
        len(results_dict),
        1,
        figsize=(12, 4 * len(results_dict)),
        sharex=True
    )
    
    if len(results_dict) == 1:
        axes = [axes]
    
    for ax, (scenario_name, results) in zip(axes, results_dict.items()):
        if results:
            ax.hist(results, bins=50, alpha=0.7, edgecolor='black', color='steelblue')
            median_val = np.median(results)
            ax.axvline(
                median_val,
                color='red',
                linestyle='--',
                linewidth=2,
                label=f'Median: {median_val:.2f}'
            )
            ax.set_ylabel('Frequency', fontsize=10)
            ax.set_title(scenario_name, fontsize=12, fontweight='bold')
            ax.legend()
            ax.grid(axis='y', alpha=0.3)
        else:
            ax.text(
                0.5, 0.5,
                'No successful simulations',
                ha='center',
                va='center',
                transform=ax.transAxes
            )
    
    axes[-1].set_xlabel(xlabel, fontsize=12)
    fig.suptitle(title, fontsize=16, fontweight='bold')
    plt.tight_layout()
    
    if save_path:
        plt.savefig(save_path, dpi=150, bbox_inches='tight')
        print(f"Generated comparison plot: {save_path}")
    
    plt.close()


def calculate_statistics(results: List[float]) -> Dict:
    """
    Calculate summary statistics for simulation results.
    
    Args:
        results: List of simulation results
    
    Returns:
        Dict containing summary statistics
    """
    if not results:
        return {
            'count': 0,
            'mean': None,
            'median': None,
            'std': None,
            'min': None,
            'max': None,
            'p25': None,
            'p75': None,
            'p90': None,
            'p95': None
        }
    
    results_array = np.array(results)
    
    return {
        'count': len(results),
        'mean': float(np.mean(results_array)),
        'median': float(np.median(results_array)),
        'std': float(np.std(results_array)),
        'min': float(np.min(results_array)),
        'max': float(np.max(results_array)),
        'p25': float(np.percentile(results_array, 25)),
        'p75': float(np.percentile(results_array, 75)),
        'p90': float(np.percentile(results_array, 90)),
        'p95': float(np.percentile(results_array, 95))
    }


def format_cost(cost: Optional[float], decimals: int = 2) -> str:
    """
    Format cost value in millions.

    Args:
        cost: Cost value, can be None.
        decimals: Number of decimal places

    Returns:
        Formatted string (e.g., "$5.23M") or "N/A" if cost is None.
    """
    if cost is None:
        return "N/A"
    return f"${cost/1e6:.{decimals}f}M"


def format_impact(impact: float, is_cost: bool = False, unit: str = "months", decimals: int = 1) -> str:
    """
    Format impact value with appropriate sign and units.
    
    Args:
        impact: Impact value
        is_cost: Whether this is a cost impact
        unit: The unit to display (e.g., "months", "%")
        decimals: Number of decimal places
    
    Returns:
        Formatted string (e.g., "+2.5 months" or "-$1.2M")
    """
    if impact is None:
        return "N/A"

    sign = "+" if impact >= 0 else ""
    
    if is_cost:
        return f"{sign}${impact/1e6:.{decimals}f}M"
    else:
        return f"{sign}{impact:.{decimals}f}{unit}"


def generate_summary_report(results_list: List[Dict]) -> str:
    """
    Generate a text summary report from multiple scenario results.
    
    Args:
        results_list: List of result dictionaries
    
    Returns:
        Formatted text report
    """
    report_lines = ["=" * 80]
    report_lines.append("MONTE CARLO SIMULATION SUMMARY REPORT")
    report_lines.append("=" * 80)
    report_lines.append("")
    
    for result in results_list:
        report_lines.append(f"Scenario: {result['scenario_name']}")
        report_lines.append("-" * 80)
        
        if 'median_timeline' in result:
            report_lines.append(f"  Median Timeline: {result['median_timeline']:.1f} months")
            if result.get('timeline_impact') is not None:
                report_lines.append(f"    Impact: {format_impact(result['timeline_impact'])}")
        
        if 'median_cost' in result:
            report_lines.append(f"  Median Cost: {format_cost(result['median_cost'])}")
            if result.get('cost_impact') is not None:
                report_lines.append(f"    Impact: {format_impact(result['cost_impact'], is_cost=True)}")
        
        if 'success_rate' in result:
            report_lines.append(f"  Success Rate: {result['success_rate']:.1f}%")
        
        if 'success_probability' in result:
            report_lines.append(f"  Success Probability: {result['success_probability']:.1f}%")
        
        report_lines.append("")
    
    report_lines.append("=" * 80)
    
    return "\n".join(report_lines)


def save_results_to_json(results_list: List[Dict], filepath: str) -> None:
    """
    Save simulation results to JSON file.
    
    Args:
        results_list: List of result dictionaries
        filepath: Path to save JSON file
    """
    import json
    
    # Convert numpy types to native Python types for JSON serialization
    def convert_types(obj):
        if isinstance(obj, (np.integer, np.floating)):
            return float(obj)
        elif isinstance(obj, np.ndarray):
            return obj.tolist()
        elif isinstance(obj, dict):
            return {key: convert_types(value) for key, value in obj.items()}
        elif isinstance(obj, list):
            return [convert_types(item) for item in obj]
        return obj
    
    serializable_results = convert_types(results_list)
    
    with open(filepath, 'w') as f:
        json.dump(serializable_results, f, indent=2)
    
    print(f"Results saved to: {filepath}")
