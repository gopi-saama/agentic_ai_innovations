# Site Optimization Module

This module provides functionality for optimizing site selection for clinical trials using multi-objective optimization algorithms.

## Overview

The Site Optimization module uses genetic algorithms to find Pareto-optimal portfolios of clinical trial sites that balance competing objectives such as timeline, cost, quality, and diversity. It supports multiple optimization strategies with different weights for these objectives.

## Directory Structure

```
site_optimisation/
├── api/                    # API endpoints and functions
│   ├── __init__.py         
│   ├── optimization.py     # Portfolio optimization endpoints
│   ├── sites.py            # Site data endpoints
│   └── strategies.py       # Strategy endpoints
│
├── core/                   # Core business logic
│   ├── __init__.py
│   ├── portfolio_service.py # Portfolio optimization service
│   └── strategies.py       # Strategy definitions and functions
│
├── models/                 # Data models
│   ├── __init__.py
│   ├── base.py             # Base models and utilities
│   ├── optimization.py     # Optimization-related models
│   └── site.py             # Site models
│
├── optimization/           # Optimization algorithms
│   ├── __init__.py
│   ├── optimizer.py        # Portfolio optimizer
│   └── problem.py          # Optimization problem definition
│
├── __init__.py             # Module exports
└── README.md               # This file
```

## Features

- **Multi-Objective Optimization**: Balance competing objectives like cost, timeline, quality, and diversity
- **Predefined Strategies**: Use predefined optimization strategies with different objective weights
- **Constraint Handling**: Apply constraints like maximum cost per patient, minimum diversity, etc.
- **API Integration**: Ready-to-use API functions for integration with web applications

## Usage

To use the site optimization module, import it in your FastAPI application:

```python
from backend.site_optimisation import (
    get_sites,
    get_strategies,
    optimize_portfolios
)
```

### Example: Getting Sites

```python
# Get all sites
sites = get_sites()
```

### Example: Getting Strategies

```python
# Get all optimization strategies
strategies = get_strategies()
```

### Example: Running Optimization

```python
# Define optimization constraints
constraints = {
    'max_cost_per_patient': 55000,
    'max_timeline_months': 28,
    'min_diversity_score': 0.15,
    'max_quality_risk_percentile': 25,
    'target_enrollment': 590
}

# Run optimization
portfolios = await optimize_portfolios(constraints)
```

## Dependencies

- pymoo: Multi-objective optimization framework
- numpy: Numerical computing
- pydantic: Data validation and serialization
