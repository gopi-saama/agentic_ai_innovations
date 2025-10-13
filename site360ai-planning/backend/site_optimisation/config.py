"""
Configuration module for the Site360AI API.

This module provides a centralized way to access configuration settings from
environment variables and config files.
"""
import os
import logging
from typing import Dict, Any, Optional
from pydantic import Field
from pydantic_settings import BaseSettings

# Configure logger
logger = logging.getLogger(__name__)

class APISettings(BaseSettings):
    """API server settings from environment variables."""
    
    # Server settings
    HOST: str = Field("0.0.0.0", env="HOST", description="Host to bind the server to")
    PORT: int = Field(8000, env="PORT", description="Port to bind the server to")
    DEBUG: bool = Field(False, env="DEBUG", description="Enable debug mode")
    LOG_LEVEL: str = Field("INFO", env="LOG_LEVEL", description="Logging level")
    
    # API settings
    API_PREFIX: str = Field("/api", env="API_PREFIX", description="API prefix for all endpoints")
    API_TITLE: str = Field("Site360AI API", env="API_TITLE", description="API title")
    API_DESCRIPTION: str = Field(
        "Portfolio Optimization API for clinical trials site selection",
        env="API_DESCRIPTION", 
        description="API description"
    )
    API_VERSION: str = Field("1.0.0", env="API_VERSION", description="API version")
    
    # Rate limiting
    RATE_LIMIT_MAX_REQUESTS: int = Field(100, env="RATE_LIMIT_MAX_REQUESTS", description="Maximum requests per window")
    RATE_LIMIT_WINDOW_SECONDS: int = Field(60, env="RATE_LIMIT_WINDOW_SECONDS", description="Rate limit window in seconds")
    
    # Database settings
    DB_HOST: str = Field("localhost", env="DB_HOST", description="Database host")
    DB_PORT: int = Field(5432, env="DB_PORT", description="Database port")
    DB_USER: str = Field("postgres", env="DB_USER", description="Database user")
    DB_PASSWORD: str = Field("", env="DB_PASSWORD", description="Database password")
    DB_NAME: str = Field("neondb", env="DB_NAME", description="Database name")
    
    # Optimization settings
    OPTIMIZATION_SEED: int = Field(42, env="OPTIMIZATION_SEED", description="Random seed for optimization")
    OPTIMIZATION_POP_SIZE: int = Field(100, env="OPTIMIZATION_POP_SIZE", description="Population size for genetic algorithm")
    OPTIMIZATION_N_GEN: int = Field(40, env="OPTIMIZATION_N_GEN", description="Number of generations for genetic algorithm")
    OPTIMIZATION_MUTATION_PROB: float = Field(0.01, env="OPTIMIZATION_MUTATION_PROB", description="Mutation probability")
    
    # Weight optimization experiment settings
    EXPERIMENT_MAX_COST_PER_PATIENT: float = Field(55000.0, env="EXPERIMENT_MAX_COST_PER_PATIENT", description="Max cost per patient for experiments")
    EXPERIMENT_MAX_TIMELINE_MONTHS: float = Field(28.0, env="EXPERIMENT_MAX_TIMELINE_MONTHS", description="Max timeline in months for experiments")
    EXPERIMENT_MIN_DIVERSITY_SCORE: float = Field(0.15, env="EXPERIMENT_MIN_DIVERSITY_SCORE", description="Min diversity score for experiments")
    EXPERIMENT_MAX_QUALITY_RISK_PERCENTILE: float = Field(25.0, env="EXPERIMENT_MAX_QUALITY_RISK_PERCENTILE", description="Max quality risk percentile for experiments")
    EXPERIMENT_TARGET_ENROLLMENT: int = Field(590, env="EXPERIMENT_TARGET_ENROLLMENT", description="Target enrollment for experiments")
    EXPERIMENT_N_TRIALS: int = Field(30, env="EXPERIMENT_N_TRIALS", description="Number of Bayesian optimization trials per strategy")
    EXPERIMENT_AUTO_UPDATE_STRATEGIES: bool = Field(False, env="EXPERIMENT_AUTO_UPDATE_STRATEGIES", description="Automatically update strategies.py with optimized weights")
    
    # CORS settings
    CORS_ORIGINS: str = Field("*", env="CORS_ORIGINS", description="Comma-separated list of allowed origins")
    
    # Cache settings
    CACHE_TIMEOUT: int = Field(300, env="CACHE_TIMEOUT", description="Cache timeout in seconds")
    
    # Monte Carlo Simulation settings
    MC_ENABLE_PARALLEL: bool = Field(True, env="MC_ENABLE_PARALLEL", description="Enable parallel processing for MC simulations")
    MC_N_JOBS: int = Field(-1, env="MC_N_JOBS", description="Number of parallel jobs for MC simulations (-1 = all CPUs)")
    MC_BATCH_SIZE: int = Field(100, env="MC_BATCH_SIZE", description="Batch size for parallel processing")
    
    class Config:
        """Pydantic config"""
        env_file = ".env"
        case_sensitive = True
        
    def get_db_url(self) -> str:
        """Get database URL."""
        return f"postgresql://{self.DB_USER}:{self.DB_PASSWORD}@{self.DB_HOST}:{self.DB_PORT}/{self.DB_NAME}"
    
    def get_cors_origins(self) -> list:
        """Get CORS origins as list."""
        if self.CORS_ORIGINS == "*":
            return ["*"]
        return [origin.strip() for origin in self.CORS_ORIGINS.split(",")]
    
    def get_optimization_config(self) -> dict:
        """Get optimization configuration parameters.
        
        Returns:
            dict: Dictionary containing optimization configuration parameters
        """
        return {
            "seed": self.OPTIMIZATION_SEED,
            "pop_size": self.OPTIMIZATION_POP_SIZE,
            "n_gen": self.OPTIMIZATION_N_GEN,
            "mutation_prob": self.OPTIMIZATION_MUTATION_PROB
        }
    
    def get_experiment_constraints(self) -> dict:
        """Get experiment constraint parameters.
        
        Returns:
            dict: Dictionary containing experiment constraint parameters
        """
        return {
            "max_cost_per_patient": self.EXPERIMENT_MAX_COST_PER_PATIENT,
            "max_timeline_months": self.EXPERIMENT_MAX_TIMELINE_MONTHS,
            "min_diversity_score": self.EXPERIMENT_MIN_DIVERSITY_SCORE,
            "max_quality_risk_percentile": self.EXPERIMENT_MAX_QUALITY_RISK_PERCENTILE,
            "target_enrollment": self.EXPERIMENT_TARGET_ENROLLMENT
        }
    
    def get_experiment_config(self) -> dict:
        """Get experiment configuration parameters.
        
        Returns:
            dict: Dictionary containing experiment configuration parameters
        """
        return {
            "n_trials": self.EXPERIMENT_N_TRIALS,
            "auto_update_strategies": self.EXPERIMENT_AUTO_UPDATE_STRATEGIES
        }
    
    def get_mc_simulation_config(self) -> dict:
        """Get Monte Carlo simulation configuration parameters.
        
        Returns:
            dict: Dictionary containing MC simulation configuration parameters
        """
        return {
            "enable_parallel": self.MC_ENABLE_PARALLEL,
            "n_jobs": self.MC_N_JOBS,
            "batch_size": self.MC_BATCH_SIZE
        }


# Create a global instance
settings = APISettings()

def get_settings() -> APISettings:
    """Get API settings.
    
    This function is meant to be used as a FastAPI dependency to provide
    configuration to endpoint handlers.
    
    Returns:
        APISettings: Configuration settings
    """
    return settings


def configure_logging() -> None:
    """Configure logging for the application."""
    log_level = getattr(logging, settings.LOG_LEVEL.upper(), logging.INFO)
    
    # Configure the root logger
    logging.basicConfig(
        level=log_level,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )
    
    # Set level for specific loggers
    logging.getLogger("uvicorn").setLevel(log_level)
    logging.getLogger("fastapi").setLevel(log_level)
    
    logger.info(f"Logging configured with level {settings.LOG_LEVEL}")
