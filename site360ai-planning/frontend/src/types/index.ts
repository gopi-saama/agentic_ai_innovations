export interface Coordinates {
  latitude?: number;
  longitude?: number;
  lat?: number;
  lng?: number;
}

export interface Site {
  id: string;
  name: string;
  country: string;
  region: string;
  enrollment_capacity?: number;
  coordinates?: Coordinates;
  historical_performance?: Record<string, any>;
  capabilities?: Record<string, any>;
  risk_profile?: Record<string, any>;
}

export interface OptimizationConstraints {
  max_cost_per_patient?: number;
  max_timeline_months?: number;
  min_diversity_score?: number;
  max_quality_risk_percentile?: number;
  target_enrollment?: number;
  region_requirements?: Record<string, number>;
  required_countries?: string[];
  required_regions?: string[];
}

export interface OptimizationWeights {
  timeline: number;
  cost: number;
  quality: number;
  diversity: number;
}

export interface PortfolioScores {
  timeline: number;
  cost: number;
  quality: number;
  diversity: number;
  composite: number;
}

export interface PortfolioMetrics {
  projected_lpi: number;
  cost_per_patient: number;
  diversity_index: number;
  risk_profile: number;
  enrollment_capacity: number;
}

export interface Strategy {
  name: string;
  weights: OptimizationWeights;
  color: string;
}

export interface Portfolio {
  id: string;
  name: string;
  sites: Site[];
  scores: PortfolioScores;
  metrics: PortfolioMetrics;
  color: string;
}

export interface ApiResponse<T> {
  success: boolean;
  error?: string;
  data?: T;
}

export interface OptimizationResult {
  portfolios: Portfolio[];
}

export interface OptimizationRunSite {
  site_id: string;
  name: string;
  country: string;
  region: string;
}

export interface StrategyDetails {
  id: number;
  strategy_name: string;
  weights: Record<string, number>;
  color: string;
  metrics: Record<string, any>;
  scores: Record<string, number>;
  sites: OptimizationRunSite[];
}

export interface OptimizationRunSummary {
  id: number;
  session_id: string;
  run_date: string;
  description?: string;
}

export interface OptimizationRun extends OptimizationRunSummary {
  constraints: Record<string, any>;
  nsga_parameters: Record<string, any>;
  strategies: StrategyDetails[];
}
