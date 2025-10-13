# .env Configuration for Weight Optimization

## Environment Variables to Add

Add these lines to your `.env` file to configure the weight optimization experiments:

```bash
# ============================================================================
# Weight Optimization Experiment Configuration
# ============================================================================

# Experiment Constraints (used during optimization experiments)
EXPERIMENT_MAX_COST_PER_PATIENT=55000.0
EXPERIMENT_MAX_TIMELINE_MONTHS=28.0
EXPERIMENT_MIN_DIVERSITY_SCORE=0.15
EXPERIMENT_MAX_QUALITY_RISK_PERCENTILE=25.0
EXPERIMENT_TARGET_ENROLLMENT=590

# Experiment Settings
EXPERIMENT_N_TRIALS=30                          # Number of Bayesian optimization trials per strategy
EXPERIMENT_AUTO_UPDATE_STRATEGIES=false         # Automatically update strategies.py with results
```

## Variable Descriptions

### Experiment Constraints

These constraints define the portfolio requirements used during weight optimization:

| Variable | Default | Description |
|----------|---------|-------------|
| `EXPERIMENT_MAX_COST_PER_PATIENT` | `55000.0` | Maximum cost per patient in USD |
| `EXPERIMENT_MAX_TIMELINE_MONTHS` | `28.0` | Maximum timeline in months |
| `EXPERIMENT_MIN_DIVERSITY_SCORE` | `0.15` | Minimum diversity score (0-1 scale) |
| `EXPERIMENT_MAX_QUALITY_RISK_PERCENTILE` | `25.0` | Maximum quality risk percentile (0-100) |
| `EXPERIMENT_TARGET_ENROLLMENT` | `590` | Target patient enrollment |

### Experiment Settings

| Variable | Default | Description |
|----------|---------|-------------|
| `EXPERIMENT_N_TRIALS` | `30` | Number of Bayesian optimization trials to run per strategy. Higher = more thorough but slower. |
| `EXPERIMENT_AUTO_UPDATE_STRATEGIES` | `false` | If `true`, automatically updates `strategies.py` with optimized weights after experiment completes. |

## Usage Examples

### Basic Usage (Use Config Defaults)

```bash
# The script will load all settings from .env
python -m backend.site_optimisation.experiments.run_weight_optimization
```

### Override Number of Trials

```bash
# Run with 50 trials instead of default 30
python -m backend.site_optimisation.experiments.run_weight_optimization --trials 50
```

### Auto-Update strategies.py

**Option 1: Via .env (Recommended)**
```bash
# In .env file:
EXPERIMENT_AUTO_UPDATE_STRATEGIES=true

# Then run:
python -m backend.site_optimisation.experiments.run_weight_optimization
```

**Option 2: Via Command-Line Flag**
```bash
python -m backend.site_optimisation.experiments.run_weight_optimization --auto-update
```

### Skip Backup When Auto-Updating

```bash
python -m backend.site_optimisation.experiments.run_weight_optimization \
    --auto-update \
    --no-backup
```

## How Auto-Update Works

When `EXPERIMENT_AUTO_UPDATE_STRATEGIES=true` or `--auto-update` flag is used:

1. ✅ **Runs optimization** with Bayesian search
2. ✅ **Creates backup** of `strategies.py` (e.g., `strategies.py.backup.20251007_184500`)
3. ✅ **Updates weights** in `strategies.py` with optimized values
4. ✅ **Preserves formatting** and strategy order
5. ✅ **Shows summary** of changes made

### Safety Features

- **Automatic backups** created before any changes (timestamped)
- **Regex-based updates** preserve file structure and comments
- **Validation** ensures only matching strategies are updated
- **Rollback** - Just restore from backup if needed

## Customizing Constraints

You can adjust constraints based on your specific trial requirements:

### Example: Tighter Budget

```bash
EXPERIMENT_MAX_COST_PER_PATIENT=45000.0      # Lower budget
EXPERIMENT_MAX_TIMELINE_MONTHS=24.0          # Faster timeline
```

### Example: More Diverse Portfolio

```bash
EXPERIMENT_MIN_DIVERSITY_SCORE=0.25          # Higher diversity requirement
EXPERIMENT_TARGET_ENROLLMENT=750             # Larger enrollment
```

### Example: Quality-Focused

```bash
EXPERIMENT_MAX_QUALITY_RISK_PERCENTILE=15.0  # Stricter quality requirements
EXPERIMENT_MAX_COST_PER_PATIENT=65000.0      # Allow higher cost for quality
```

## Best Practices

1. **Start with defaults** - The default values are reasonable for most scenarios
2. **Use realistic constraints** - Match your actual trial requirements
3. **Enable auto-update** - Saves manual work and reduces errors
4. **Keep backups** - Don't use `--no-backup` unless you're certain
5. **Test single strategy first** - Use `--strategy "Speed-Optimized"` to verify setup
6. **More trials = better results** - But takes longer (30 is a good balance)

## Troubleshooting

### Constraints Too Tight

If optimization finds no feasible solutions:
```bash
# Relax constraints in .env
EXPERIMENT_MAX_COST_PER_PATIENT=65000.0      # Increase budget
EXPERIMENT_MIN_DIVERSITY_SCORE=0.10          # Lower diversity requirement
```

### Optimization Taking Too Long

```bash
# Reduce trials
EXPERIMENT_N_TRIALS=15

# Or test single strategy
python -m backend.site_optimisation.experiments.run_weight_optimization \
    --strategy "Speed-Optimized" \
    --trials 10
```

### Auto-Update Not Working

1. Check file permissions on `strategies.py`
2. Verify backup directory is writable
3. Check logs for error messages
4. Try manual update instead

## Command-Line Reference

```bash
# All available options
python -m backend.site_optimisation.experiments.run_weight_optimization \
    --trials 40 \                    # Number of trials (overrides .env)
    --strategy "Speed-Optimized" \   # Specific strategy to optimize
    --output results.json \          # Output file path
    --auto-update \                  # Auto-update strategies.py
    --no-backup                      # Skip backup creation
```

## Related Files

- **Config**: `/backend/site_optimisation/config.py` - Loads these settings
- **Updater**: `/backend/site_optimisation/experiments/strategies_updater.py` - Handles auto-update
- **Target**: `/backend/site_optimisation/core/strategies.py` - File that gets updated
- **Results**: `optimization_results.json` - Detailed results saved here
