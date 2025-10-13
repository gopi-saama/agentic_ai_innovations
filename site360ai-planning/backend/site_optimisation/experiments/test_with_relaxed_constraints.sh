#!/bin/bash
# Test weight optimization with relaxed constraints to verify implementation

echo "=================================================="
echo "Testing Weight Optimization with Relaxed Constraints"
echo "=================================================="
echo ""

# Change to project root
cd "$(dirname "$0")/../../.."

# Export relaxed constraints
export EXPERIMENT_MAX_COST_PER_PATIENT=75000.0
export EXPERIMENT_MAX_TIMELINE_MONTHS=36.0
export EXPERIMENT_MIN_DIVERSITY_SCORE=0.10
export EXPERIMENT_MAX_QUALITY_RISK_PERCENTILE=35.0
export EXPERIMENT_TARGET_ENROLLMENT=590

# Run optimization with more trials
echo "Running optimization with relaxed constraints..."
echo "This should produce meaningful improvements (>0%)."
echo ""

uv run python -m backend.site_optimisation.experiments.run_weight_optimization \
    --trials 20 \
    --output relaxed_optimization_results.json

echo ""
echo "=================================================="
echo "Check the improvement percentages above."
echo "With relaxed constraints, you should see non-zero improvements."
echo "=================================================="
