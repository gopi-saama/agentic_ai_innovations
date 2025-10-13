"""Test enrollment rate conversion logic."""
import sys
sys.path.insert(0, '/Users/gopinathbalu/Workspace/Office/site360ai-planning/backend')

from site_optimisation.mc_simulation.data_converter import convert_strategy_sites_to_simulation_format

# Test cases with MONTHLY enrollment_rate formats
test_sites = [
    {
        'id': 'SITE_001',
        'name': 'Site 1 - Patients/Month (Absolute)',
        'country': 'USA',
        'region': 'North America',
        'enrollment_capacity': 100,
        'historical_performance': {
            'enrollment_rate': 3.5,  # 3.5 patients/month (absolute count)
            'cost_per_patient': 5000
        },
        'risk_profile': {'dropout_risk': 0.1}
    },
    {
        'id': 'SITE_002',
        'name': 'Site 2 - Monthly Probability (High)',
        'country': 'Germany',
        'region': 'Europe',
        'enrollment_capacity': 80,
        'historical_performance': {
            'enrollment_rate': 0.7,  # 70% of capacity per month
            'cost_per_patient': 6000
        },
        'risk_profile': {'dropout_risk': 0.12}
    },
    {
        'id': 'SITE_003',
        'name': 'Site 3 - Monthly Probability (Low)',
        'country': 'Japan',
        'region': 'Asia',
        'enrollment_capacity': 90,
        'historical_performance': {
            'enrollment_rate': 0.08,  # 8% of capacity per month
            'cost_per_patient': 4500
        },
        'risk_profile': {'dropout_risk': 0.08}
    },
]

print("="*80)
print("ENROLLMENT RATE CONVERSION TEST")
print("="*80)

df = convert_strategy_sites_to_simulation_format(test_sites)

print("\nConversion Results:")
print("-"*80)
for idx, row in df.iterrows():
    site_id = row['id']
    orig_rate = next(s['historical_performance']['enrollment_rate'] for s in test_sites if s['id'] == site_id)
    converted_rate = row['enrollment_rate']
    capacity = row['enrollment_capacity']
    monthly_patients = capacity * converted_rate
    
    print(f"\n{row['name']}:")
    print(f"  Original enrollment_rate: {orig_rate}")
    print(f"  Converted to probability: {converted_rate:.4f} ({converted_rate*100:.2f}%)")
    print(f"  Capacity: {capacity}")
    print(f"  Expected monthly enrollment: {monthly_patients:.2f} patients")
    print(f"  Time to enroll 590 patients: {590/monthly_patients:.1f} months (this site alone)")

print("\n" + "="*80)
print("Total Portfolio Analysis:")
print("="*80)
total_capacity = df['enrollment_capacity'].sum()
avg_rate = df['enrollment_rate'].mean()
expected_monthly = (df['enrollment_capacity'] * df['enrollment_rate']).sum()
print(f"Total capacity: {total_capacity}")
print(f"Average enrollment rate: {avg_rate:.4f} ({avg_rate*100:.2f}%)")
print(f"Expected monthly enrollment: {expected_monthly:.2f} patients")
print(f"Estimated time to 590 patients: {590/expected_monthly:.1f} months")
print("\n✅ Realistic timeline: Should be 15-35 months for a typical clinical trial")
