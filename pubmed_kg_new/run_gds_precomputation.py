"""
GDS Pre-computation Script for PubMed Knowledge Graph
=====================================================

This script connects to a Neo4j database using credentials from a config.json file
and runs Graph Data Science (GDS) algorithms to pre-calculate author metrics.

Specifically, it computes and stores:
1.  PageRank (`pageRankScore`): To measure an author's general influence.
2.  Degree Centrality (`collaboratorCount`): To efficiently count unique collaborators.

These pre-calculated properties make real-time KOL detection queries significantly faster.

To run:
    python run_gds_precomputation.py
"""

import json
import logging
import os
from neo4j import GraphDatabase
from neo4j.exceptions import ClientError

# --- Configuration ---
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)

CONFIG_FILE = 'config.json'
GRAPH_NAME = 'author-collaboration-graph'

def load_config(file_path: str) -> dict:
    """Loads the Neo4j configuration from the specified JSON file."""
    try:
        with open(file_path, 'r') as f:
            config = json.load(f)
        
        # Prioritize environment variable for password for better security
        if 'NEO4J_PASSWORD' in os.environ:
            config['neo4j']['password'] = os.environ['NEO4J_PASSWORD']
            logging.info("Loaded Neo4j password from environment variable.")

        return config['neo4j']
    except FileNotFoundError:
        logging.error(f"Configuration file not found at '{file_path}'. Please create it.")
        exit(1)
    except KeyError:
        logging.error(f"'{file_path}' is missing the 'neo4j' section.")
        exit(1)

class GDSPreprocessor:
    """Handles the connection and execution of GDS pre-computation queries."""

    def __init__(self, uri, user, password, database):
        """Initializes the database driver."""
        self.driver = GraphDatabase.driver(uri, auth=(user, password))
        self.database = database
        logging.info(f"Successfully connected to Neo4j at {uri} (Database: '{database}')")

    def close(self):
        """Closes the database connection."""
        if self.driver:
            self.driver.close()
            logging.info("Database connection closed.")

    def _execute_query(self, query: str, query_params: dict = None, db: str = None):
        """Helper function to execute a Cypher query."""
        if query_params is None:
            query_params = {}
        try:
            with self.driver.session(database=db or self.database) as session:
                session.run(query, query_params)
        except ClientError as e:
            logging.error(f"A Neo4j client error occurred: {e.message}")
            if "Unknown function 'gds.proc.list'" in e.message:
                logging.error("Hint: The Graph Data Science (GDS) plugin does not appear to be installed on your database.")
            raise
        except Exception as e:
            logging.error(f"An unexpected error occurred during query execution: {e}")
            raise
    
    def check_gds_installed(self):
        """Checks if the GDS plugin is available on the database."""
        logging.info("Checking for GDS plugin installation...")
        try:
            self._execute_query("RETURN gds.version() AS version")
            logging.info("GDS plugin is installed.")
            return True
        except ClientError as e:
            logging.error(f"Failed to verify GDS installation: {e.message}")
            return False
        except Exception as e:
            logging.error(f"An unexpected error occurred while checking for GDS: {e}")
            return False

    def cleanup_previous_run(self):
        """Drops the GDS graph projection and properties if they already exist."""
        logging.info(f"Checking for and cleaning up previous GDS runs for graph '{GRAPH_NAME}'...")
        
        # Drop graph projection if it exists
        self._execute_query(
            f"""
            CALL gds.graph.exists('{GRAPH_NAME}') YIELD exists
            WITH exists
            WHERE exists
            CALL gds.graph.drop('{GRAPH_NAME}') YIELD graphName
            RETURN 'Dropped graph ' + graphName AS result
            """
        )
        
        # Remove old properties from Author nodes in batches
        logging.info("Removing old GDS properties (pageRankScore, collaboratorCount) from Author nodes...")
        cleanup_query = """
        MATCH (a:Author)
        WHERE a.pageRankScore IS NOT NULL OR a.collaboratorCount IS NOT NULL
        CALL (a) {
            REMOVE a.pageRankScore, a.collaboratorCount
        } IN TRANSACTIONS OF 10000 ROWS
        """
        self._execute_query(cleanup_query)
        logging.info("Cleanup complete.")

    def run_all_precomputations(self):
        """Executes the full GDS pre-computation pipeline."""
        
        # 1. Project the author collaboration graph into memory
        logging.info(f"Step 1/3: Projecting author collaboration graph '{GRAPH_NAME}' into memory...")
        projection_query = """
        CALL gds.graph.project(
            $graph_name,
            'Author',
            {
                COLLABORATES_WITH: {
                    type: 'UNDIRECTED',
                    orientation: 'UNDIRECTED'
                }
            },
            {
                relationshipQuery: 'MATCH (a1:Author)-[:AUTHORED]->(:Paper)<-[:AUTHORED]-(a2:Author) WHERE id(a1) < id(a2) RETURN id(a1) AS source, id(a2) AS target'
            }
        )
        """
        self._execute_query(projection_query, {'graph_name': GRAPH_NAME})
        logging.info("Graph projection successful.")
        
        # 2. Run PageRank and write back the results
        logging.info("Step 2/3: Running PageRank algorithm...")
        pagerank_query = """
        CALL gds.pageRank.write(
            $graph_name,
            { writeProperty: 'pageRankScore' }
        )
        """
        self._execute_query(pagerank_query, {'graph_name': GRAPH_NAME})
        logging.info("PageRank scores calculated and written to Author nodes as 'pageRankScore'.")
        
        # 3. Run Degree Centrality and write back the results
        logging.info("Step 3/3: Running Degree Centrality for collaborator count...")
        degree_query = """
        CALL gds.degree.write(
            $graph_name,
            { writeProperty: 'collaboratorCount' }
        )
        """
        self._execute_query(degree_query, {'graph_name': GRAPH_NAME})
        logging.info("Collaborator counts calculated and written to Author nodes as 'collaboratorCount'.")
        
        # 4. Clean up the in-memory graph projection
        logging.info(f"Dropping in-memory graph projection '{GRAPH_NAME}'...")
        self._execute_query(f"CALL gds.graph.drop('{GRAPH_NAME}')")
        logging.info("GDS pre-computation finished successfully!")

def main():
    """Main function to orchestrate the GDS pre-computation."""
    logging.info("--- Starting GDS Pre-computation Script ---")
    
    # Load configuration
    neo4j_config = load_config(CONFIG_FILE)
    
    preprocessor = None
    try:
        # Initialize the preprocessor
        preprocessor = GDSPreprocessor(
            uri=neo4j_config['uri'],
            user=neo4j_config['username'],
            password=neo4j_config['password'],
            database=neo4j_config['database']
        )
        
        # Verify GDS is installed before proceeding
        if not preprocessor.check_gds_installed():
            logging.warning("""GDS plugin is not found or not properly installed.
            You have two options:
            
            1. Install the GDS plugin:
               - Download from https://neo4j.com/download-center/#graphdatascience
               - Place the .jar file in your Neo4j plugins directory
               - Restart your Neo4j server
               - Run this script again
               
            2. Skip this pre-computation step (the script will exit now)
               - Your knowledge graph will work without these additional metrics,
               - But some advanced querying capabilities may be limited.
            """)
            return # Stop execution if GDS is not found
        
        # Run cleanup and then the main computations
        preprocessor.cleanup_previous_run()
        preprocessor.run_all_precomputations()
        
    except Exception as e:
        logging.error(f"An error occurred during the GDS pre-computation process: {e}")
    finally:
        if preprocessor:
            preprocessor.close()

if __name__ == "__main__":
    main()
