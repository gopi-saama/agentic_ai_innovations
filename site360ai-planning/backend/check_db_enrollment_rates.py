"""Check actual enrollment rates in the database."""
import sys
sys.path.insert(0, '/Users/gopinathbalu/Workspace/Office/site360ai-planning/backend')

from backend.db.optimization import get_optimization_run_details

# Get the most recent optimization run (ID 51 from your terminal)
run_id = 51

print("="*80)
print(f"Checking enrollment rates for Optimization Run #{run_id}")
print("="*80)

try:
    run_details = get_optimization_run_details(run_id)
    
    if not run_details:
        print(f"No run found with ID {run_id}")
        sys.exit(1)
    
    strategies = run_details.get('strategies', [])
    
    if not strategies:
        print("No strategies found")
        sys.exit(1)
    
    # Check first strategy
    strategy = strategies[0]
    sites = strategy.get('sites', [])
    
    print(f"\nStrategy: {strategy.get('strategy_name')}")
    print(f"Total sites: {len(sites)}")
    print("\n" + "-"*80)
    print(f"{'Site':<30} {'Capacity':<12} {'Enrollment Rate':<20} {'Interpretation'}")
    print("-"*80)
    
    enrollment_rates = []
    
    for site in sites[:10]:  # Show first 10 sites
        name = site.get('name', 'Unknown')[:28]
        capacity = site.get('enrollment_capacity', 0)
        hist_perf = site.get('historical_performance', {})
        enrollment_rate = hist_perf.get('enrollment_rate', 0)
        enrollment_rates.append(enrollment_rate)
        
        if enrollment_rate > 1:
            interpretation = f"{enrollment_rate:.1f} patients/month"
        else:
            interpretation = f"{enrollment_rate*100:.1f}% monthly"
        
        print(f"{name:<30} {capacity:<12} {enrollment_rate:<20.3f} {interpretation}")
    
    print("\n" + "="*80)
    print("SUMMARY")
    print("="*80)
    
    if enrollment_rates:
        avg_rate = sum(enrollment_rates) / len(enrollment_rates)
        min_rate = min(enrollment_rates)
        max_rate = max(enrollment_rates)
        
        print(f"Average enrollment_rate: {avg_rate:.3f}")
        print(f"Min enrollment_rate: {min_rate:.3f}")
        print(f"Max enrollment_rate: {max_rate:.3f}")
        
        if avg_rate > 0.15 and avg_rate < 1:
            print(f"\n⚠️  WARNING: Average rate {avg_rate:.1%} monthly is VERY HIGH")
            print("   This will complete enrollment in 2-5 months!")
            print("   Typical clinical trials: 3-10% monthly (0.03-0.10)")
        elif avg_rate >= 1:
            print(f"\n✓ Rates appear to be in patients/month format")
        else:
            print(f"\n✓ Rates appear reasonable for monthly probabilities")
            
except Exception as e:
    print(f"Error: {e}")
    import traceback
    traceback.print_exc()
