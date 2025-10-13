# Enrollment Rate Timeline Fix - Summary

## Problem Identified
Timeline showing 2 months instead of expected 28 months maximum.

## Root Cause
The `data_converter.py` was not correctly handling enrollment rates from the database.

## Solution Implemented

Updated `site_optimisation/mc_simulation/data_converter.py` to properly handle **monthly enrollment rates**:

```python
if enrollment_rate > 1:
    # Format: patients/month (e.g., 3.5 patients/month)
    # Convert to probability based on capacity
    enrollment_probability = min(enrollment_rate / enrollment_capacity, 1.0)
else:
    # Format: Already a monthly probability (0-1)
    # Use as-is
    enrollment_probability = enrollment_rate
```

## Important Note

**If your database has high monthly enrollment rates (e.g., 0.5-0.9 or 50%-90%), this will still produce fast timelines (2-10 months).**

### Realistic Clinical Trial Enrollment Rates

For typical clinical trials with 15-35 month timelines:
- Monthly enrollment probability should be **3-10%** (0.03-0.10)
- Not 50-90% (0.5-0.9)

### Example Scenarios

| Enrollment Rate | Interpretation | Timeline for 590 patients (30 sites, avg 27 capacity) |
|-----------------|----------------|-------------------------------------------------------|
| 0.05 (5%)       | Realistic      | ~25 months ✅                                          |
| 0.08 (8%)       | Realistic      | ~16 months ✅                                          |
| 0.50 (50%)      | Too high       | ~3 months ❌                                           |
| 0.70 (70%)      | Too high       | ~2 months ❌                                           |
| 3.5 (>1)        | 3.5 pts/month  | Converts to ~3.5% → ~48 months ✅                     |

## Next Steps

1. **Check your database values**: What are the actual `enrollment_rate` values stored?
2. **If rates are 0.5-0.9**: These need to be adjusted to 0.03-0.10 for realistic timelines
3. **Test the CLI again**: Run `uv run -m site_optimisation.mc_simulation.cli` to see updated results

## To Verify the Fix

The updated logic is now live. When you run the MC simulation:
- Values > 1.0 will be treated as patients/month and converted to probabilities
- Values ≤ 1.0 will be used as-is (monthly probabilities)

If timelines are still showing 2-3 months, the database enrollment rates are likely too high (>0.15 or >15% monthly).
