"""
Example usage of the enhanced MC simulator with comprehensive metrics.
"""
import pandas as pd
from site_optimisation.mc_simulation.scenarios import (
    ScenarioRunner, 
    MAX_COST_PER_PATIENT,
    MAX_TIMELINE_MONTHS,
    MIN_DIVERSITY_SCORE,
    MAX_QUALITY_RISK_PERCENTILE,
    TARGET_ENROLLMENT
)


def analyze_portfolio_risk(sites_df: pd.DataFrame):
    """
    Comprehensive risk analysis using MC simulation.
    
    Args:
        sites_df: DataFrame with site information
    """
    # Initialize scenario runner
    runner = ScenarioRunner(
        sites_df=sites_df,
        patients_target=TARGET_ENROLLMENT,
        n_simulations=1000,
        max_months=120
    )
    
    print("="*80)
    print("MONTE CARLO SIMULATION - COMPREHENSIVE METRICS ANALYSIS")
    print("="*80)
    
    # Display constraints
    print(f"\nConstraints:")
    print(f"  • Max Cost per Patient:  ${MAX_COST_PER_PATIENT:,.0f}")
    print(f"  • Max Timeline:          {MAX_TIMELINE_MONTHS} months")
    print(f"  • Min Diversity Score:   {MIN_DIVERSITY_SCORE}")
    print(f"  • Max Quality Risk:      {MAX_QUALITY_RISK_PERCENTILE}%")
    print(f"  • Target Enrollment:     {TARGET_ENROLLMENT} patients")
    
    # Run baseline
    print("\n" + "-"*80)
    print("BASELINE SCENARIO")
    print("-"*80)
    baseline = runner.run_baseline()
    print_summary(baseline)
    
    # Define scenarios to test
    scenarios = [
        ("Site Dropout", lambda: runner.run_site_dropout(n_sites_dropped=5)),
        ("Underperformance", lambda: runner.run_site_underperformance(n_sites=10, performance_reduction=0.3)),
        ("Increased Dropout", lambda: runner.run_increased_dropout(dropout_increase_percent=0.2)),
    ]
    
    # Run all scenarios
    results = {}
    for name, scenario_func in scenarios:
        print("\n" + "-"*80)
        print(f"SCENARIO: {name.upper()}")
        print("-"*80)
        result = scenario_func()
        print_summary(result)
        results[name] = result
    
    # Comparative analysis
    print("\n" + "="*80)
    print("COMPARATIVE IMPACT ANALYSIS")
    print("="*80)
    print_comparison_table(baseline, results)
    
    # Risk assessment
    print("\n" + "="*80)
    print("RISK ASSESSMENT")
    print("="*80)
    assess_risks(baseline, results)


def print_summary(result):
    """Print a summary of simulation results."""
    print(f"\n📊 Metrics Summary:")
    print(f"  • Success Rate:      {result.success_rate:.1f}%")
    print(f"  • Timeline:          {result.median_timeline:.1f} months")
    print(f"  • Cost per Patient:  ${result.median_cost_per_patient:,.0f}")
    print(f"  • Diversity:         {result.median_diversity:.3f}")
    print(f"  • Quality Risk:      {result.median_quality_risk:.1f}%")
    print(f"  • Enrollment:        {result.median_enrollment:.0f} patients")
    
    # Constraint compliance
    compliant = result.meets_constraints
    print(f"\n{'✅' if compliant else '❌'} Constraint Compliance: {'PASS' if compliant else 'FAIL'}")
    
    violations = result.get_constraint_violations()
    if violations:
        print(f"\n⚠️  Violations Detected:")
        for metric, details in violations.items():
            print(f"  • {metric}: {details['actual']:.2f} (violation: {details['violation']:.2f})")
    
    # Impact vs baseline (if available)
    if result.timeline_impact is not None:
        print(f"\n📈 Impact vs Baseline:")
        print(f"  • Timeline:          {result.timeline_impact:+.1f} months")
        print(f"  • Cost per Patient:  ${result.cost_per_patient_impact:+,.0f}")
        print(f"  • Diversity:         {result.diversity_impact:+.3f}")
        print(f"  • Quality Risk:      {result.quality_risk_impact:+.1f}%")
        print(f"  • Enrollment:        {result.enrollment_impact:+.0f} patients")


def print_comparison_table(baseline, scenarios):
    """Print comparison table of all scenarios."""
    print(f"\n{'Metric':<20} {'Baseline':<15} ", end="")
    for name in scenarios.keys():
        print(f"{name:<20} ", end="")
    print()
    print("-" * (20 + 15 + 20 * len(scenarios)))
    
    metrics = [
        ("Timeline (mo)", "median_timeline", ":.1f"),
        ("Cost/Patient", "median_cost_per_patient", ":,.0f"),
        ("Diversity", "median_diversity", ":.3f"),
        ("Quality Risk %", "median_quality_risk", ":.1f"),
        ("Enrollment", "median_enrollment", ":.0f"),
    ]
    
    for metric_name, attr, fmt in metrics:
        baseline_val = getattr(baseline, attr)
        # Format the baseline value using the format spec
        formatted_baseline = format(baseline_val, fmt)
        print(f"{metric_name:<20} {formatted_baseline:<15} ", end="")
        for result in scenarios.values():
            val = getattr(result, attr)
            impact_attr = attr.replace("median_", "") + "_impact"
            impact = getattr(result, impact_attr, 0)
            
            # Color code based on metric type
            if "cost" in attr or "timeline" in attr or "quality_risk" in attr:
                # Lower is better
                indicator = "📉" if impact < 0 else "📈" if impact > 0 else "➡️"
            else:
                # Higher is better (diversity, enrollment)
                indicator = "📈" if impact > 0 else "📉" if impact < 0 else "➡️"
            
            # Format the value using the format spec
            formatted_val = format(val, fmt)
            print(f"{formatted_val:<18} {indicator} ", end="")
        print()


def assess_risks(baseline, scenarios):
    """Assess overall risk across scenarios."""
    print(f"\n🎯 Key Findings:\n")
    
    # Check baseline compliance
    if baseline.meets_constraints:
        print("✅ Baseline portfolio meets all constraints")
    else:
        print("❌ Baseline portfolio violates constraints:")
        for metric, details in baseline.get_constraint_violations().items():
            print(f"   • {metric}: {details['violation']:.2f} over limit")
    
    # Analyze scenario impacts
    print(f"\n📊 Scenario Impact Analysis:")
    
    worst_timeline = max(scenarios.values(), key=lambda r: r.median_timeline)
    print(f"  • Worst timeline impact: {worst_timeline.scenario_name} "
          f"({worst_timeline.timeline_impact:+.1f} months)")
    
    worst_cost = max(scenarios.values(), key=lambda r: r.median_cost_per_patient)
    print(f"  • Highest cost impact: {worst_cost.scenario_name} "
          f"(${worst_cost.cost_per_patient_impact:+,.0f} per patient)")
    
    worst_diversity = min(scenarios.values(), key=lambda r: r.median_diversity)
    print(f"  • Worst diversity impact: {worst_diversity.scenario_name} "
          f"({worst_diversity.diversity_impact:+.3f})")
    
    # Constraint violations across scenarios
    violation_count = sum(1 for r in scenarios.values() if not r.meets_constraints)
    print(f"\n⚠️  {violation_count}/{len(scenarios)} scenarios violate constraints")
    
    print(f"\n💡 Recommendations:")
    if violation_count > 0:
        print("  • Consider adding backup sites to improve resilience")
        print("  • Review diversity requirements - may need geographical expansion")
        print("  • Implement contingency plans for underperforming scenarios")
    else:
        print("  • Portfolio shows good resilience across risk scenarios")
        print("  • Continue monitoring for early warning signs")


if __name__ == "__main__":
    # Example: Create sample portfolio
    import numpy as np
    np.random.seed(42)
    
    sites = []
    for i in range(30):
        sites.append({
            'id': f'SITE_{i:03d}',
            'name': f'Site {i+1}',
            'country': np.random.choice(['USA', 'Germany', 'Japan', 'Canada']),
            'region': np.random.choice(['North America', 'Europe', 'Asia']),
            'enrollment_capacity': np.random.randint(15, 40),
            'enrollment_rate': np.random.uniform(0.03, 0.10),  # Monthly enrollment rate (3-10% of capacity)
            'cost_per_patient': np.random.uniform(40000, 60000),
            'dropout_risk': np.random.uniform(0.05, 0.20)
        })
    
    sites_df = pd.DataFrame(sites)
    analyze_portfolio_risk(sites_df)
