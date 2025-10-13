# Detailed Documentation of Dynamic Scenario System Changes

This document provides a comprehensive breakdown of all changes made to implement the dynamic scenario simulation system that integrates with database data.

## Table of Contents

1. [New Files](#new-files)
2. [Changes to `scenario_registry.py`](#changes-to-scenario_registrypy)
3. [Changes to `scenario_simulation_service.py`](#changes-to-scenario_simulation_servicepy)
4. [Integration Points](#integration-points)
5. [Database Schema References](#database-schema-references)

## New Files

### `scenario_data_service.py`

Created a new service layer to interface between the database and the simulation system.

- **Class Structure**:
  - `ScenarioDataService` class with methods for retrieving and processing scenario data
  - Singleton instance `scenario_data_service` for global access

- **Key Methods**:
  1. `__init__(self, db_client=None)`: Initializes with optional database client and default metrics
  2. `get_historical_impact_parameters(self, scenario_type: str)`: Retrieves impact parameters from database for a specific scenario type
  3. `get_affected_regions_by_impact(self, scenario_type: str)`: Determines regions most likely to be affected by a scenario
  4. `get_vulnerable_sites(self, scenario_type: str, limit: int = 5)`: Identifies specific sites most vulnerable to a scenario
  5. `get_realistic_mitigation_strategies(self, scenario_type: str, severity: str)`: Retrieves data-driven mitigation strategies
  6. `calculate_site_specific_impact(self, site: Site, scenario_type: str)`: Calculates site-specific impact multipliers
  7. `get_baseline_metrics_from_db(self, portfolio_id: str)`: Gets actual baseline metrics for a portfolio
  8. `_get_default_impact_parameters(self, scenario_type: str)`: Provides default impact parameters when database is unavailable
  9. `_get_default_affected_regions(self, scenario_type: str)`: Provides default affected regions when database is unavailable

- **Database Interfaces**:
  - Placeholder SQL queries for fetching historical impact data
  - Placeholder SQL queries for region vulnerability metrics
  - Placeholder SQL queries for site vulnerability data
  - Placeholder SQL queries for mitigation effectiveness
  - Placeholder SQL queries for site resilience metrics
  - Placeholder SQL queries for portfolio baseline metrics

- **Error Handling**:
  - Each database method includes try-except blocks
  - Falls back to default values when database is unavailable or errors occur

## Changes to `scenario_registry.py`

### Function: `create_scenario_parameters`

**Signature Changes**:
- Added `portfolio_id: Optional[str] = None` parameter to allow portfolio-specific customization

**Implementation Changes**:
1. Added import statement: `from .scenario_data_service import scenario_data_service`
2. Enhanced docstring with parameter descriptions and return value
3. Fetch dynamic impact parameters: `impact_params = scenario_data_service.get_historical_impact_parameters(scenario_type)`
4. Fetch affected regions: `affected_regions = scenario_data_service.get_affected_regions_by_impact(scenario_type)`
5. Fetch vulnerable sites: `vulnerable_sites = scenario_data_service.get_vulnerable_sites(scenario_type)`
6. Apply severity multipliers to impact parameters dynamically
7. Changed default scenario parameters structure:
   - Set `type` to `scenario_type` directly
   - Use impact parameter values from `impact_params`
   - Use affected regions and sites from database
   - Include all impact types: enrollment, timeline, cost, quality, diversity
8. Simplified scenario type-specific updates to only include essential fields:
   - `id`
   - `name`
   - `description`
   - `probability`
   - Scenario-specific fields like `affected_indicators`
9. Removed all hardcoded impact values
10. Removed redundant type assignments in scenario updates

## Changes to `scenario_simulation_service.py`

### Method: `__init__`

**Implementation Changes**:
1. Added import statement: `from .scenario_data_service import scenario_data_service`
2. Added data service instance: `self.data_service = scenario_data_service`
3. Added comment about avoiding circular imports

### Method: `simulate_scenario`

**Implementation Changes**:
1. Enhanced baseline metrics retrieval:
   - Check if portfolio has an ID: `if 'id' in portfolio:`
   - Fetch metrics from database if ID exists: `baseline_metrics = self.data_service.get_baseline_metrics_from_db(portfolio['id'])`
   - Fall back to default metrics only when necessary

### Method: `_run_monte_carlo_simulation`

**Implementation Changes**:
1. Added additional distribution arrays:
   - `quality_distribution = []`
   - `diversity_distribution = []`
2. Added random variations for quality and diversity impacts:
   ```python
   quality_variation = self._generate_normal(
       scenario.get('quality_impact', 0),
       abs(scenario.get('quality_impact', 0) * 0.3 or 0.01)
   )
   
   diversity_variation = self._generate_normal(
       scenario.get('diversity_impact', 0),
       abs(scenario.get('diversity_impact', 0) * 0.3 or 0.01)
   )
   ```
3. Added site-specific impact calculation:
   - Initialized accumulators for weighted impacts
   - For each affected site:
     - Get site-specific multipliers: `enrollment_multiplier, timeline_multiplier = self.data_service.calculate_site_specific_impact(site, scenario['type'])`
     - Weight by site enrollment rate
     - Accumulate weighted impacts
   - Calculate average weighted impacts
4. Enhanced impact calculations to use the weighted averages
5. Added quality and diversity impact calculations with distributions
6. Added calculation of median values for all metrics
7. Enhanced enrollment risk calculation:
   - Added affected proportion adjustment: `adjusted_severity = severity_multiplier * (0.7 + (0.3 * affected_proportion))`
8. Added confidence interval calculations:
   ```python
   confidence = config['confidence_level']
   lower_percentile = (1 - confidence) * 50
   upper_percentile = 100 - lower_percentile
   ```
9. Enhanced return value to include:
   - Updated impacted metrics with median values
   - Quality and diversity distributions
   - Confidence intervals for timeline and cost
   - Affected proportion

### Method: `_generate_mitigation_strategies`

**Implementation Changes**:
1. Added data-driven mitigation strategy retrieval:
   ```python
   data_driven_strategies = self.data_service.get_realistic_mitigation_strategies(
       scenario['type'], scenario['severity']
   )
   ```
2. Added early return for data-driven strategies:
   ```python
   if data_driven_strategies:
       return data_driven_strategies
   ```
3. Maintained existing hardcoded strategies as fallback
4. Updated strategy wording to be more concise and actionable
5. Added comment structure to improve readability

## Integration Points

### Circular Import Prevention

- Used local imports in `__init__` method to prevent circular imports:
  ```python
  # Import here to avoid circular imports
  from .scenario_data_service import scenario_data_service
  ```

### Error Handling and Fallbacks

- Each database-dependent method includes fallback values
- Service can operate without a database connection
- Default parameters are comprehensive and match previous hardcoded values

### Simulation Flow Integration

1. **Data Retrieval Flow**:
   - Scenario creation fetches parameters from database
   - Simulation service fetches baseline metrics and site-specific factors
   - Mitigation strategy generation uses effectiveness data

2. **Calculation Integration**:
   - Site-specific impacts weighted by enrollment rates
   - Confidence intervals based on simulation configuration
   - Multi-factor adjustment of severity effects

## Database Schema References

The implementation references the following database tables that need to be implemented:

1. `scenario_historical_impacts`:
   - Fields: scenario_type, enrollment_impact, timeline_impact, cost_impact, quality_impact, diversity_impact

2. `region_vulnerability_metrics`:
   - Fields: region_name, scenario_vulnerability_score, scenario_type

3. `site_vulnerability_metrics`:
   - Fields: site_name, scenario_type, vulnerability_score

4. `mitigation_effectiveness`:
   - Fields: strategy_description, scenario_type, severity, effectiveness_score

5. `site_resilience_metrics`:
   - Fields: site_id, historical_resilience_score, adaptability_score

6. `portfolio_metrics`:
   - Fields: portfolio_id, avg_timeline, avg_cost_per_patient, quality_score, diversity_score, enrollment_risk_score

These tables would need to be populated with appropriate data to fully leverage the dynamic capabilities of the new system.
