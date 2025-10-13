"""
Test script for MC simulator with comprehensive metrics.
"""
import pandas as pd
import numpy as np
from site_optimisation.mc_simulation.scenarios import ScenarioRunner, MAX_COST_PER_PATIENT, MAX_TIMELINE_MONTHS, MIN_DIVERSITY_SCORE, MAX_QUALITY_RISK_PERCENTILE, TARGET_ENROLLMENT


def create_sample_sites():
    """Create sample site data for testing."""
    np.random.seed(42)
    
    sites = []
    regions = ['North America', 'Europe', 'Asia']
    countries = {
        'North America': ['USA', 'Canada'],
        'Europe': ['Germany', 'France', 'UK'],
        'Asia': ['Japan', 'South Korea', 'Singapore']
    }
    
    site_id = 1
    for region in regions:
        for country in countries[region]:
            for i in range(5):  # 5 sites per country
                sites.append({
                    'id': f'SITE_{site_id:03d}',
                    'name': f'{country} Site {i+1}',
                    'country': country,
                    'region': region,
                    'enrollment_capacity': np.random.randint(20, 50),
                    'enrollment_rate': np.random.uniform(0.3, 0.7),
                    'cost_per_patient': np.random.uniform(35000, 65000),
                    'dropout_risk': np.random.uniform(0.05, 0.25)
                })
                site_id += 1
    
    return pd.DataFrame(sites)


def print_result(result):
    """Print simulation result with all metrics."""
    print(f"\n{'='*80}")
    print(f"Scenario: {result.scenario_name}")
    print(f"{'='*80}")
    print(f"Success Rate: {result.success_rate:.1f}%")
    print(f"\nMedian Metrics:")
    print(f"  Timeline:           {result.median_timeline:.1f} months")
    print(f"  Total Cost:         ${result.median_cost:,.0f}")
    print(f"  Cost per Patient:   ${result.median_cost_per_patient:,.0f}")
    print(f"  Diversity:          {result.median_diversity:.3f}")
    print(f"  Quality Risk:       {result.median_quality_risk:.1f}%")
    print(f"  Enrollment:         {result.median_enrollment:.0f} patients")
    
    print(f"\nConstraint Compliance:")
    print(f"  Cost/Patient:  {'✓' if result.median_cost_per_patient <= MAX_COST_PER_PATIENT else '✗'} "
          f"({result.median_cost_per_patient:,.0f} vs {MAX_COST_PER_PATIENT:,.0f})")
    print(f"  Timeline:      {'✓' if result.median_timeline <= MAX_TIMELINE_MONTHS else '✗'} "
          f"({result.median_timeline:.1f} vs {MAX_TIMELINE_MONTHS})")
    print(f"  Diversity:     {'✓' if result.median_diversity >= MIN_DIVERSITY_SCORE else '✗'} "
          f"({result.median_diversity:.3f} vs {MIN_DIVERSITY_SCORE})")
    print(f"  Quality Risk:  {'✓' if result.median_quality_risk <= MAX_QUALITY_RISK_PERCENTILE else '✗'} "
          f"({result.median_quality_risk:.1f}% vs {MAX_QUALITY_RISK_PERCENTILE}%)")
    print(f"  Enrollment:    {'✓' if result.median_enrollment >= TARGET_ENROLLMENT else '✗'} "
          f"({result.median_enrollment:.0f} vs {TARGET_ENROLLMENT})")
    
    if result.timeline_impact is not None:
        print(f"\nImpact vs Baseline:")
        print(f"  Timeline:         {result.timeline_impact:+.1f} months")
        print(f"  Total Cost:       ${result.cost_impact:+,.0f}")
        print(f"  Cost/Patient:     ${result.cost_per_patient_impact:+,.0f}")
        print(f"  Diversity:        {result.diversity_impact:+.3f}")
        print(f"  Quality Risk:     {result.quality_risk_impact:+.1f}%")
        print(f"  Enrollment:       {result.enrollment_impact:+.0f} patients")
    
    violations = result.get_constraint_violations()
    if violations:
        print(f"\n⚠️  Constraint Violations:")
        for metric, details in violations.items():
            print(f"  {metric}: {details['actual']:.2f} (exceeds limit by {details['violation']:.2f})")


def main():
    """Run MC simulation tests with all metrics."""
    print("Creating sample sites...")
    sites_df = create_sample_sites()
    print(f"Created {len(sites_df)} sites across {sites_df['region'].nunique()} regions and {sites_df['country'].nunique()} countries")
    
    print(f"\nSimulation Constraints:")
    print(f"  MAX_COST_PER_PATIENT:        ${MAX_COST_PER_PATIENT:,.0f}")
    print(f"  MAX_TIMELINE_MONTHS:         {MAX_TIMELINE_MONTHS}")
    print(f"  MIN_DIVERSITY_SCORE:         {MIN_DIVERSITY_SCORE}")
    print(f"  MAX_QUALITY_RISK_PERCENTILE: {MAX_QUALITY_RISK_PERCENTILE}%")
    print(f"  TARGET_ENROLLMENT:           {TARGET_ENROLLMENT}")
    
    # Initialize scenario runner
    runner = ScenarioRunner(
        sites_df=sites_df,
        patients_target=TARGET_ENROLLMENT,
        n_simulations=100,  # Reduced for quick testing
        max_months=120
    )
    
    # Run baseline
    print("\n" + "="*80)
    print("Running Baseline Simulation...")
    print("="*80)
    baseline = runner.run_baseline()
    print_result(baseline)
    
    # Run a scenario: site dropout
    print("\n" + "="*80)
    print("Running Scenario: Site Dropout...")
    print("="*80)
    dropout_result = runner.run_site_dropout(n_sites_dropped=10)
    print_result(dropout_result)
    
    # Run another scenario: site underperformance
    print("\n" + "="*80)
    print("Running Scenario: Site Underperformance...")
    print("="*80)
    underperformance = runner.run_site_underperformance(n_sites=15, performance_reduction=0.4)
    print_result(underperformance)
    
    print("\n" + "="*80)
    print("Test completed successfully!")
    print("="*80)


if __name__ == "__main__":
    main()
