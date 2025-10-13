"""
Database operations for optimization runs and strategies.
"""
import logging
from typing import List, Dict, Any, Optional
from datetime import datetime
from psycopg2.extras import Json, RealDictCursor

from backend.site_optimisation.models.optimization import OptimizationConstraints, PortfolioCandidate

logger = logging.getLogger(__name__)

def create_optimization_tables():
    """
    Create tables for optimization run data if they don't exist
    """
    from backend.db.connection import get_db_connection
    conn = get_db_connection()
    cur = conn.cursor()
    
    try:
        # Create optimization_runs table
        cur.execute("""
        CREATE TABLE IF NOT EXISTS optimization_runs (
            id SERIAL PRIMARY KEY,
            session_id VARCHAR(100) NOT NULL,
            run_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            constraints JSONB NOT NULL,
            nsga_parameters JSONB NOT NULL,
            description TEXT
        )
        """)
        
        # Create optimization_strategies table to store strategy data for each run
        cur.execute("""
        CREATE TABLE IF NOT EXISTS optimization_strategies (
            id SERIAL PRIMARY KEY,
            run_id INTEGER REFERENCES optimization_runs(id) ON DELETE CASCADE,
            strategy_name VARCHAR(100) NOT NULL,
            weights JSONB NOT NULL,
            color VARCHAR(20) NOT NULL,
            metrics JSONB NOT NULL,
            scores JSONB NOT NULL
        )
        """)
        
        # Create optimization_sites table to store selected sites for each strategy
        cur.execute("""
        CREATE TABLE IF NOT EXISTS optimization_sites (
            id SERIAL PRIMARY KEY,
            strategy_id INTEGER REFERENCES optimization_strategies(id) ON DELETE CASCADE,
            site_id VARCHAR(100) NOT NULL
        )
        """)
        
        conn.commit()
        logger.info("Optimization tables created or already exist")
    except Exception as e:
        conn.rollback()
        logger.error(f"Error creating optimization tables: {str(e)}")
        raise
    finally:
        cur.close()
        conn.close()


def save_optimization_run(
    session_id: str,
    constraints: OptimizationConstraints,
    nsga_parameters: Dict[str, Any],
    portfolios: List[PortfolioCandidate],
    description: str = None
) -> int:
    """
    Save optimization run data to the database
    
    Args:
        session_id: Unique identifier for the optimization session
        constraints: Optimization constraints used
        nsga_parameters: NSGA algorithm parameters (pop_size, mutation_prob, n_gen, etc.)
        portfolios: List of portfolio candidates
        description: Optional description of the run
        
    Returns:
        The ID of the created optimization run
    """
    from backend.db.connection import get_db_connection
    conn = get_db_connection()
    cur = conn.cursor()
    
    try:
        # Insert optimization run data
        cur.execute(
            """
            INSERT INTO optimization_runs (session_id, constraints, nsga_parameters, description)
            VALUES (%s, %s, %s, %s)
            RETURNING id
            """,
            (
                session_id,
                Json(constraints.model_dump()),
                Json(nsga_parameters),
                description
            )
        )
        
        run_id = cur.fetchone()[0]
        logger.debug(f"Created optimization run with ID {run_id}")
        
        # Insert strategy data for each portfolio
        for portfolio in portfolios:
            cur.execute(
                """
                INSERT INTO optimization_strategies (run_id, strategy_name, weights, color, metrics, scores)
                VALUES (%s, %s, %s, %s, %s, %s)
                RETURNING id
                """,
                (
                    run_id,
                    portfolio.name,
                    Json({
                        "timeline": portfolio.scores.timeline,
                        "cost": portfolio.scores.cost,
                        "quality": portfolio.scores.quality,
                        "diversity": portfolio.scores.diversity,
                    }),
                    portfolio.color,
                    Json(portfolio.metrics.model_dump()),
                    Json(portfolio.scores.model_dump())
                )
            )
            
            strategy_id = cur.fetchone()[0]
            logger.debug(f"Created strategy {portfolio.name} with ID {strategy_id}")
            
            # Insert site data for each site in the portfolio
            site_values = [(strategy_id, site.id) for site in portfolio.sites]
            
            # Use executemany for better performance with multiple sites
            cur.executemany(
                """
                INSERT INTO optimization_sites (strategy_id, site_id)
                VALUES (%s, %s)
                """,
                site_values
            )
        
        conn.commit()
        logger.info(f"Successfully saved optimization run {run_id} with {len(portfolios)} portfolios")
        return run_id
        
    except Exception as e:
        conn.rollback()
        logger.error(f"Error saving optimization run: {str(e)}")
        raise
    finally:
        cur.close()
        conn.close()


def get_optimization_runs():
    """
    Retrieve all optimization runs
    
    Returns:
        List of optimization run data
    """
    from backend.db.connection import get_db_connection
    conn = get_db_connection(cursor_factory=RealDictCursor)
    cur = conn.cursor()
    
    try:
        cur.execute("""
            SELECT id, session_id, 
                   run_date::TEXT, 
                   constraints, 
                   nsga_parameters, 
                   description 
            FROM optimization_runs 
            ORDER BY run_date DESC
        """)
        
        runs = cur.fetchall()
        logger.info(f"Retrieved {len(runs)} optimization runs")
        return runs
    except Exception as e:
        logger.error(f"Error retrieving optimization runs: {str(e)}")
        raise
    finally:
        cur.close()
        conn.close()


def get_optimization_run_details(run_id: int):
    """
    Retrieve detailed information about an optimization run
    
    Args:
        run_id: ID of the optimization run
        
    Returns:
        Dictionary with run details including strategies and sites
    """
    from backend.db.connection import get_db_connection
    conn = get_db_connection(cursor_factory=RealDictCursor)
    cur = conn.cursor()
    
    try:
        # Get run details
        cur.execute("SELECT * FROM optimization_runs WHERE id = %s", (run_id,))
        run = cur.fetchone()
        
        if not run:
            logger.warning(f"No optimization run found with ID {run_id}")
            return None
        
        # Format the datetime for JSON serialization
        if isinstance(run['run_date'], datetime):
            run['run_date'] = run['run_date'].isoformat()
        
        # Get strategies
        cur.execute("SELECT * FROM optimization_strategies WHERE run_id = %s", (run_id,))
        strategies = cur.fetchall()
        
        # Get sites for each strategy with complete data for MC simulation
        for strategy in strategies:
            cur.execute("""
                SELECT 
                    s.id, 
                    s.name, 
                    s.country, 
                    s.region,
                    s.enrollment_capacity,
                    s.historical_performance,
                    s.capabilities,
                    s.risk_profile,
                    s.coordinates
                FROM optimization_sites os
                JOIN sites s ON os.site_id = s.id
                WHERE os.strategy_id = %s
            """, (strategy['id'],))
            
            sites = cur.fetchall()
            strategy['sites'] = sites
        
        run['strategies'] = strategies
        logger.info(f"Retrieved details for optimization run {run_id} with {len(strategies)} strategies")
        return run
        
    except Exception as e:
        logger.error(f"Error retrieving optimization run details: {str(e)}")
        raise
    finally:
        cur.close()
        conn.close()


def delete_optimization_run(run_id: int) -> bool:
    """
    Delete an optimization run and its related data
    
    Args:
        run_id: ID of the optimization run to delete
        
    Returns:
        True if successful, False otherwise
    """
    from backend.db.connection import get_db_connection
    conn = get_db_connection()
    cur = conn.cursor()
    
    try:
        # Check if run exists
        cur.execute("SELECT id FROM optimization_runs WHERE id = %s", (run_id,))
        if cur.fetchone() is None:
            logger.warning(f"No optimization run found with ID {run_id} to delete")
            return False
            
        # The ON DELETE CASCADE constraint will handle related records
        cur.execute("DELETE FROM optimization_runs WHERE id = %s", (run_id,))
        conn.commit()
        
        logger.info(f"Successfully deleted optimization run {run_id}")
        return True
    except Exception as e:
        conn.rollback()
        logger.error(f"Error deleting optimization run {run_id}: {str(e)}")
        return False
    finally:
        cur.close()
        conn.close()
