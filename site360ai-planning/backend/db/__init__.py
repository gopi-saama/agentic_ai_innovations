"""
Database operations module for the Site360AI application.
"""
# Legacy database connection (raw psycopg2)
from backend.db.connection import get_db_connection

# Legacy optimization functions (raw psycopg2)
from backend.db.optimization import (
    create_optimization_tables,
    save_optimization_run,
    get_optimization_runs,
    get_optimization_run_details,
    delete_optimization_run
)

# Legacy site functions (raw psycopg2)
from backend.db.sites import (
    get_site_details,
    get_all_sites
)

# SQLAlchemy models
from backend.db.sqlalchemy_models import (
    Base,
    OptimizationRun,
    OptimizationStrategy,
    OptimizationSite,
    Site,
    create_db_engine,
    create_db_session_factory,
    create_all_tables,
    get_db_session
)

# SQLAlchemy operations
from backend.db.sqlalchemy_operations import (
    save_optimization_run_sqlalchemy,
    get_optimization_runs_sqlalchemy,
    get_optimization_run_details_sqlalchemy,
    delete_optimization_run_sqlalchemy,
    get_site_details_sqlalchemy,
    get_all_sites_sqlalchemy
)

# Database service
from backend.db.database import (
    get_db,
    db_session_context,
    with_db_session,
    initialize_database,
    check_database_connection
)

__all__ = [
    # Legacy functions
    'get_db_connection',
    'create_optimization_tables',
    'save_optimization_run',
    'get_optimization_runs',
    'get_optimization_run_details',
    'delete_optimization_run',
    'get_site_details',
    'get_all_sites',
    
    # SQLAlchemy models
    'Base',
    'OptimizationRun',
    'OptimizationStrategy',
    'OptimizationSite',
    'Site',
    'create_db_engine',
    'create_db_session_factory',
    'create_all_tables',
    'get_db_session',
    
    # SQLAlchemy operations
    'save_optimization_run_sqlalchemy',
    'get_optimization_runs_sqlalchemy',
    'get_optimization_run_details_sqlalchemy',
    'delete_optimization_run_sqlalchemy',
    'get_site_details_sqlalchemy',
    'get_all_sites_sqlalchemy',
    
    # Database service
    'get_db',
    'db_session_context',
    'with_db_session',
    'initialize_database',
    'check_database_connection'
]