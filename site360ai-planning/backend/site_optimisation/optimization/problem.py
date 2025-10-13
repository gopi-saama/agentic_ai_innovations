import logging
import numpy as np
from typing import List
from pymoo.core.problem import Problem

logger = logging.getLogger(__name__)

from backend.site_optimisation.models.site import Site
from backend.site_optimisation.models.optimization import OptimizationConstraints, OptimizationWeights, PortfolioMetrics


class PortfolioOptimizationProblem(Problem):
    """
    Portfolio optimization problem definition for pymoo.

    This class defines the objectives and constraints for the NSGA-II algorithm.
    Uses multi-objective optimization (NSGA-II) with 4 independent objectives.
    """
    
    def __init__(self, sites: List[Site], constraints: OptimizationConstraints, weights: OptimizationWeights):
        self.sites = sites
        self.constraints = constraints
        self.weights = weights
        self.n_sites = len(sites)
        
        logger.debug(f"PortfolioOptimizationProblem initialized in multi-objective mode")
        logger.debug(f"Weights for final selection: timeline={weights.timeline}, cost={weights.cost}, quality={weights.quality}, diversity={weights.diversity}")
        
        if not constraints.target_enrollment:
            raise ValueError("'target_enrollment' is a required parameter in constraints.")
        self.target_enrollment = constraints.target_enrollment

        # dynamically determine normalization bounds from the data
        all_costs = [s.historical_performance.get('cost_per_patient', 35000) for s in sites if s.historical_performance]
        all_risks = [s.risk_profile.get('deviation_rate', 0.15) * 100 for s in sites if s.risk_profile]
        
        self.norm_bounds = {
            'cost_min': min(all_costs) if all_costs else 30000,
            'cost_max': max(all_costs) if all_costs else 60000,
            'risk_min': min(all_risks) if all_risks else 0.20,
            'risk_max': max(all_risks) if all_risks else 0.30,
            'timeline_min': 12, 'timeline_max': 48,
            'diversity_min': 0, 'diversity_max': 1
        }

        # Multi-objective mode: 4 independent objectives
        n_objectives = 4
        logger.debug(f"Number of objectives: {n_objectives}")
        
        super().__init__(
            n_var=self.n_sites,
            n_obj=n_objectives,
            n_constr=7,  # Seven constraints: cost, timeline, diversity, quality, enrollment, country, region
            xl=0, xu=1, vtype=bool
        )

    def _evaluate(self, x, out, *args, **kwargs):
        objectives = []
        constraints_violation = []

        for individual_x in x:
            selected_sites_indices = np.where(individual_x)[0]
            
            if len(selected_sites_indices) == 0:
                # Worst-case objectives
                f = [1.0] * 4
                g = [1.0] * self.n_constr  # All constraints violated
            else:
                selected_sites = [self.sites[i] for i in selected_sites_indices]
                metrics = self._calculate_portfolio_metrics(selected_sites)
                
                # Calculate normalized objectives (all to be minimized)
                timeline_obj = self._normalize(metrics.projected_lpi, self.norm_bounds['timeline_min'], self.norm_bounds['timeline_max'])
                cost_obj = self._normalize(metrics.cost_per_patient, self.norm_bounds['cost_min'], self.norm_bounds['cost_max'])
                quality_obj = self._normalize(metrics.risk_profile, self.norm_bounds['risk_min'], self.norm_bounds['risk_max'])
                diversity_obj = 1 - self._normalize(metrics.diversity_index, self.norm_bounds['diversity_min'], self.norm_bounds['diversity_max'])  # Invert for minimization
                
                # Multi-objective: return all 4 objectives separately
                logger.debug(f"Objectives: timeline={timeline_obj:.4f}, cost={cost_obj:.4f}, quality={quality_obj:.4f}, diversity={diversity_obj:.4f}")
                f = [timeline_obj, cost_obj, quality_obj, diversity_obj]
                
                # constraints (<= 0 for feasibility)
                g = [
                    metrics.cost_per_patient - self.constraints.max_cost_per_patient if self.constraints.max_cost_per_patient else 0,
                    metrics.projected_lpi - self.constraints.max_timeline_months if self.constraints.max_timeline_months else 0,
                    self.constraints.min_diversity_score - metrics.diversity_index if self.constraints.min_diversity_score else 0,
                    metrics.risk_profile - self.constraints.max_quality_risk_percentile if self.constraints.max_quality_risk_percentile else 0,
                    self.target_enrollment - metrics.enrollment_capacity
                ]

                # constraint is violated if the value is > 0.
                # 6. Country Constraint
                country_violation = 0
                if self.constraints.required_countries:
                    required = set(self.constraints.required_countries)
                    selected = {s.country for s in selected_sites}
                    # calculate how many required countries are missing
                    country_violation = len(required - selected)
                g.append(country_violation)
                
                # 7. Region Constraint
                region_violation = 0
                if self.constraints.required_regions:
                    required = set(self.constraints.required_regions)
                    selected = {s.region for s in selected_sites}
                    # calculate how many required regions are missing
                    region_violation = len(required - selected)
                g.append(region_violation)

            objectives.append(f)
            constraints_violation.append(g)

        out["F"] = np.array(objectives)
        out["G"] = np.array(constraints_violation)

    def _normalize(self, value: float, min_val: float, max_val: float) -> float:
        """Normalize a value to a 0-1 range."""
        if max_val == min_val:
            return 0.0
        return max(0, min(1, (value - min_val) / (max_val - min_val)))

    def _calculate_portfolio_metrics(self, sites: List[Site]) -> PortfolioMetrics:
        """Calculate metrics for a portfolio of sites based on the selected calculation method."""
        if not sites:
            return PortfolioMetrics(
                projected_lpi=self.norm_bounds['timeline_max'],
                cost_per_patient=self.norm_bounds['cost_max'],
                diversity_index=0,
                risk_profile=self.norm_bounds['risk_max'],
                enrollment_capacity=0
            )

        num_sites = len(sites)
        total_capacity = sum(s.enrollment_capacity for s in sites if s.enrollment_capacity)

        # shared metric calculations
        total_cost = sum(s.historical_performance.get('cost_per_patient', 35000) for s in sites if s.historical_performance)
        avg_cost = total_cost / num_sites if num_sites > 0 else self.norm_bounds['cost_max']

        total_risk = sum(s.risk_profile.get('deviation_rate', 0.15) for s in sites if s.risk_profile)
        avg_risk = total_risk / num_sites if num_sites > 0 else 1.0

        # standardized diversity calculation
        regions = len(set(s.region for s in sites))
        countries = len(set(s.country for s in sites))
        diversity_index = (np.sqrt(regions * countries) / num_sites) if num_sites > 0 else 0

        # Corrected LPI Calculation based on Enrollment Achievement Rate
        total_monthly_enrollment = 0
        for site in sites:
            if site.enrollment_capacity and site.historical_performance:
                # Use 'avg_trial_duration' from historical performance, with a fallback to 18 months.
                trial_duration_months = site.historical_performance.get('avg_trial_duration', 18)
                if not trial_duration_months or trial_duration_months <= 0:
                    trial_duration_months = 18

                # Historical achievement rate (e.g., 0.83 for 83%)
                achievement_rate = site.historical_performance.get('enrollment_rate', 0.8)
                # Number of patients historically enrolled
                historical_patients = site.enrollment_capacity * achievement_rate
                # Pace: patients per month
                monthly_pace = historical_patients / trial_duration_months
                total_monthly_enrollment += monthly_pace

        # Projected LPI (Last Patient In) is the time to enroll all patients.
        # We add a 3-month buffer for site activation and data lock.
        if total_monthly_enrollment > 0:
            projected_lpi = (self.target_enrollment / total_monthly_enrollment) + 3
        else:
            projected_lpi = self.norm_bounds['timeline_max']  # Fallback to max timeline

        return PortfolioMetrics(
            projected_lpi=projected_lpi,
            cost_per_patient=avg_cost,
            diversity_index=diversity_index,
            risk_profile=avg_risk * 100,  # Convert to percentile
            enrollment_capacity=total_capacity
        )
