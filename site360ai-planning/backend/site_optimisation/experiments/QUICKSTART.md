# Quick Start: Finding Optimal Strategy Weights

## 🎯 Goal

Find the best weight values for each optimization strategy that produce maximum efficiency for their objectives:

- **Speed-Optimized** → Find weights that minimize timeline
- **Cost-Optimized** → Find weights that minimize cost
- **Quality-Focused** → Find weights that minimize risk
- **Diversity-Maximized** → Find weights that maximize diversity
- **Balanced** → Find weights that balance all objectives

## 🚀 Quick Run (3 minutes)

### Step 1: Configure .env (Optional)

Add these to your `.env` file to customize experiment settings:

```bash
# Experiment constraints (defaults are good for most cases)
EXPERIMENT_MAX_COST_PER_PATIENT=55000.0
EXPERIMENT_MAX_TIMELINE_MONTHS=28.0
EXPERIMENT_MIN_DIVERSITY_SCORE=0.15
EXPERIMENT_MAX_QUALITY_RISK_PERCENTILE=25.0
EXPERIMENT_TARGET_ENROLLMENT=590

# Experiment settings
EXPERIMENT_N_TRIALS=30                     # Number of optimization trials
EXPERIMENT_AUTO_UPDATE_STRATEGIES=false    # Auto-update strategies.py
```

See `ENV_CONFIG.md` for full documentation.

### Step 2: Install Dependencies

```bash
# From project root
uv pip install -e .
```

This installs Optuna (added to setup.py) along with existing dependencies.

### Step 3: Run Optimization

```bash
# From project root
python -m backend.site_optimisation.experiments.run_weight_optimization
```

**What happens:**
- Tests 30 different weight combinations per strategy using Bayesian Optimization
- Runs actual portfolio optimizations to measure outcomes
- Takes ~10-15 minutes for all 5 strategies
- Saves results to `optimization_results.json`

### Step 3: Review Results

The script will print:

```
================================================================================
RECOMMENDED WEIGHTS FOR strategies.py
================================================================================

Speed-Optimized:
    weights=OptimizationWeights(
        timeline=4.23,
        cost=0.82,
        quality=1.15,
        diversity=1.03
    ),
...
```

### Step 4: Apply Optimal Weights

**Option A: Automatic (Recommended)**

Enable auto-update in `.env`:
```bash
EXPERIMENT_AUTO_UPDATE_STRATEGIES=true
```

Or use the flag:
```bash
python -m backend.site_optimisation.experiments.run_weight_optimization --auto-update
```

This will:
- ✅ Create a timestamped backup of `strategies.py`
- ✅ Automatically update weights with optimized values
- ✅ Show before/after comparison

**Option B: Manual**

Copy the recommended weights to:
```
backend/site_optimisation/core/strategies.py
```

Replace the current hardcoded values with the optimized ones.

## 🔬 Test Single Strategy (Faster)

To test just one strategy:

```bash
# Only optimize Speed-Optimized strategy with 20 trials (~2-3 minutes)
python -m backend.site_optimisation.experiments.run_weight_optimization \
    --strategy "Speed-Optimized" \
    --trials 20
```

## 📊 Understanding Results

### Example Output

```
Speed-Optimized:
  Baseline weights: {'timeline': 3.0, 'cost': 1.0, 'quality': 1.0, 'diversity': 1.0}
  Optimal weights:  {'timeline': 4.23, 'cost': 0.82, 'quality': 1.15, 'diversity': 1.03}
  Improvement:      +12.45%
  Baseline metric:  24.56 months
  Optimal metric:   21.50 months
```

**Interpretation:**
- Current weights produce 24.56 month average timeline
- Optimal weights produce 21.50 month average timeline
- **12.45% improvement** in timeline efficiency!

### Weight Meaning

- **Higher weight** = More important for this strategy
- **Lower weight** = Less important (can sacrifice this metric)

Example:
- Speed-Optimized: `timeline=4.23` → Timeline heavily influences selection
- Speed-Optimized: `cost=0.82` → Cost is less important (acceptable to spend more for speed)

## ⚙️ Advanced Options

### More Thorough Search

```bash
# 50 trials per strategy (~20-25 minutes)
python -m backend.site_optimisation.experiments.run_weight_optimization --trials 50
```

### Custom Output Location

```bash
python -m backend.site_optimisation.experiments.run_weight_optimization \
    --output results/experiment_2025_10_07.json
```

### Available Strategies

- `Speed-Optimized`
- `Cost-Optimized`
- `Quality-Focused`
- `Diversity-Maximized`
- `Balanced`
- `Hybrid-Speed-Quality` - Optimizes both timeline and quality together
- `Hybrid-Cost-Diversity` - Optimizes cost while maximizing diversity

## 🧪 How It Works

1. **Bayesian Optimization** (via Optuna)
   - Intelligently explores weight combinations
   - Learns from previous trials to suggest better weights
   - Much faster than grid search

2. **Real Optimization Runs**
   - Each weight combination runs actual NSGA-II optimization
   - Uses real site data from your database
   - Measures actual portfolio metrics

3. **Objective-Driven Selection**
   - For Speed-Optimized: Finds weights that minimize `projected_lpi`
   - For Cost-Optimized: Finds weights that minimize `cost_per_patient`
   - etc.

## 📈 Expected Improvements

Based on initial testing, you can expect:
- **5-15% improvement** in primary metric for each strategy
- More consistent portfolio outputs
- Better differentiation between strategies

## ⚠️ Important Notes

- Uses standard constraints (adjust in script if needed)
- Requires database connection (loads sites)
- Results are deterministic (uses seed=42)
- Safe to run multiple times - won't modify any files

## 🔄 Workflow

1. **Run experiment** → Get optimal weights
2. **Review results** → Check improvement percentages
3. **Update strategies.py** → Apply optimal weights
4. **Test in production** → Verify portfolio quality
5. **Re-run periodically** → As site data changes

## 🆘 Troubleshooting

**"ModuleNotFoundError: No module named 'optuna'"**
```bash
uv pip install optuna
```

**"No sites loaded"**
- Ensure database is running
- Check database connection in config

**"Optimization takes too long"**
- Reduce trials: `--trials 10`
- Test single strategy: `--strategy "Speed-Optimized"`

## 📚 More Information

See `README.md` for detailed documentation and advanced usage.
