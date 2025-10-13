"""Debug script to understand timeline calculation."""
import numpy as np
import pandas as pd
from site_optimisation.mc_simulation.simulator import TrialSimulator

np.random.seed(42)

# Create sample sites with adjusted enrollment rates
sites = []
for i in range(30):
    sites.append({
        'id': f'SITE_{i:03d}',
        'name': f'Site {i+1}',
        'country': np.random.choice(['USA', 'Germany', 'Japan', 'Canada']),
        'region': np.random.choice(['North America', 'Europe', 'Asia']),
        'enrollment_capacity': np.random.randint(15, 40),
        'enrollment_rate': np.random.uniform(0.03, 0.10),
        'cost_per_patient': np.random.uniform(40000, 60000),
        'dropout_risk': np.random.uniform(0.05, 0.20)
    })

sites_df = pd.DataFrame(sites)

print("Site Configuration:")
print(f"  • Number of sites: {len(sites_df)}")
print(f"  • Total capacity: {sites_df['enrollment_capacity'].sum()}")
print(f"  • Avg enrollment rate: {sites_df['enrollment_rate'].mean():.3f}")
print(f"  • Expected monthly enrollment: {(sites_df['enrollment_capacity'] * sites_df['enrollment_rate']).sum():.1f} patients")
print(f"  • Target enrollment: 590 patients")
print(f"  • Estimated months to complete: {590 / (sites_df['enrollment_capacity'] * sites_df['enrollment_rate']).sum():.1f} months")

# Run a single simulation with detailed tracking
simulator = TrialSimulator(sites_df, patients_target=590, max_months=120)

# Let's manually track one simulation
print("\nRunning single simulation with tracking...")
np.random.seed(42)
result = simulator.run_single_simulation(random_seed=42)
print(f"\nResult: {result[0]} months to complete")
print(f"Total enrolled: {result[5]} patients")
print(f"Total cost: ${result[1]:,.0f}")
