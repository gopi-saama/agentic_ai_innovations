"""
SQLAlchemy models for the Site360AI application.
"""
from datetime import datetime
from typing import Dict, Any, Optional, List

from sqlalchemy import Column, Integer, String, DateTime, ForeignKey, Float, Boolean, JSON, Table, create_engine
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import relationship, sessionmaker
from sqlalchemy.sql import func

from backend.site_optimisation.config import settings

# Create SQLAlchemy base class
Base = declarative_base()

# Define models
class OptimizationRun(Base):
    """Model representing an optimization run."""
    __tablename__ = "optimization_runs"
    
    id = Column(Integer, primary_key=True)
    session_id = Column(String(100), nullable=False)
    run_date = Column(DateTime, default=func.now())
    constraints = Column(JSON, nullable=False)
    nsga_parameters = Column(JSON, nullable=False)
    description = Column(String, nullable=True)
    
    # Relationships
    strategies = relationship("OptimizationStrategy", back_populates="run", cascade="all, delete-orphan")
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert the model to a dictionary."""
        return {
            "id": self.id,
            "session_id": self.session_id,
            "run_date": self.run_date.isoformat() if self.run_date else None,
            "constraints": self.constraints,
            "nsga_parameters": self.nsga_parameters,
            "description": self.description,
            "strategies": [strategy.to_dict() for strategy in self.strategies]
        }


class OptimizationStrategy(Base):
    """Model representing an optimization strategy within a run."""
    __tablename__ = "optimization_strategies"
    
    id = Column(Integer, primary_key=True)
    run_id = Column(Integer, ForeignKey("optimization_runs.id", ondelete="CASCADE"))
    strategy_name = Column(String(100), nullable=False)
    weights = Column(JSON, nullable=False)
    color = Column(String(20), nullable=False)
    metrics = Column(JSON, nullable=False)
    scores = Column(JSON, nullable=False)
    
    # Relationships
    run = relationship("OptimizationRun", back_populates="strategies")
    sites = relationship("OptimizationSite", back_populates="strategy", cascade="all, delete-orphan")
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert the model to a dictionary."""
        return {
            "id": self.id,
            "run_id": self.run_id,
            "strategy_name": self.strategy_name,
            "weights": self.weights,
            "color": self.color,
            "metrics": self.metrics,
            "scores": self.scores,
            "sites": [site.to_dict() for site in self.sites]
        }


class OptimizationSite(Base):
    """Model representing a site selected in an optimization strategy."""
    __tablename__ = "optimization_sites"
    
    id = Column(Integer, primary_key=True)
    strategy_id = Column(Integer, ForeignKey("optimization_strategies.id", ondelete="CASCADE"))
    site_id = Column(String(100), nullable=False)
    
    # Relationships
    strategy = relationship("OptimizationStrategy", back_populates="sites")
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert the model to a dictionary."""
        return {
            "id": self.id,
            "strategy_id": self.strategy_id,
            "site_id": self.site_id
        }


class SiteBackup(Base):
    """Model representing a clinical trial site backup."""
    __tablename__ = "sites_backup"
    
    id = Column(String(100), primary_key=True)
    name = Column(String(255), nullable=False)
    country = Column(String(100), nullable=False)
    region = Column(String(100), nullable=False)
    enrollment_capacity = Column(Integer, nullable=True)
    historical_performance = Column(JSON, nullable=True)
    capabilities = Column(JSON, nullable=True)
    risk_profile = Column(JSON, nullable=True)
    coordinates = Column(JSON, nullable=True)

    def to_dict(self) -> Dict[str, Any]:
        """Convert the model to a dictionary."""
        return {
            "id": self.id,
            "name": self.name,
            "country": self.country,
            "region": self.region,
            "enrollment_capacity": self.enrollment_capacity,
            "historical_performance": self.historical_performance,
            "capabilities": self.capabilities,
            "risk_profile": self.risk_profile,
            "coordinates": self.coordinates
        }


class Site(Base):
    """Model representing a clinical trial site."""
    __tablename__ = "sites"

    id = Column(String(100), primary_key=True)
    name = Column(String(255), nullable=False)
    country = Column(String(100), nullable=False)
    region = Column(String(100), nullable=False)
    enrollment_capacity = Column(Integer, nullable=True)
    historical_performance = Column(JSON, nullable=True)
    capabilities = Column(JSON, nullable=True)
    risk_profile = Column(JSON, nullable=True)
    coordinates = Column(JSON, nullable=True)
    avg_trial_duration = Column(Float, nullable=True)

    def to_dict(self) -> Dict[str, Any]:
        """Convert the model to a dictionary."""
        return {
            "id": self.id,
            "name": self.name,
            "country": self.country,
            "region": self.region,
            "enrollment_capacity": self.enrollment_capacity,
            "historical_performance": self.historical_performance,
            "capabilities": self.capabilities,
            "risk_profile": self.risk_profile,
            "coordinates": self.coordinates,
            "avg_trial_duration": self.avg_trial_duration
        }


# Create engine and session
def create_db_engine():
    """Create a SQLAlchemy engine for database connection."""
    db_url = settings.get_db_url()
    return create_engine(db_url, echo=settings.DEBUG)


def create_db_session_factory(engine=None):
    """Create a SQLAlchemy session factory."""
    if engine is None:
        engine = create_db_engine()
    return sessionmaker(bind=engine)


def create_all_tables():
    """Create all tables in the database."""
    engine = create_db_engine()
    Base.metadata.create_all(engine)


def get_db_session():
    """Get a new database session."""
    session_factory = create_db_session_factory()
    session = session_factory()
    try:
        yield session
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()
