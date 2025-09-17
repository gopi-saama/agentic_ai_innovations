import os
from neo4j import GraphDatabase
from dotenv import load_dotenv

# Load environment variables from a .env file for security
load_dotenv()

class Neo4jUpdater:
    """
    A class to connect to a Neo4j database and update nodes.
    """
    def __init__(self, uri, user, password, database):
        """
        Initializes the Neo4jUpdater with database connection details.
        Establishes a connection to the Neo4j database.
        """
        self.uri = uri
        self.user = user
        self.password = password
        self.database = database
        self.driver = None
        try:
            self.driver = GraphDatabase.driver(self.uri, auth=(self.user, self.password))
            self.driver.verify_connectivity()
            print("Successfully connected to Neo4j database.")
        except Exception as e:
            print(f"Failed to connect to Neo4j: {e}")
            raise

    def close(self):
        """
        Closes the database connection.
        """
        if self.driver:
            self.driver.close()
            print("Neo4j connection closed.")

    def add_embedding_properties(self):
        """
        Updates all 'Paper' nodes to include 'title_embeddings' and
        'abstract_embeddings' properties, initialized as empty lists.
        It also creates vector indexes on these new properties for future use.
        """
        if not self.driver:
            print("No active database connection.")
            return

        # Create vector indexes first for efficient querying later.
        # The dimension (768) is based on the 'microsoft/BiomedNLP-BiomedBERT-base-uncased-abstract-fulltext' model.
        # The similarity function 'cosine' is a common choice for text embeddings.
        index_queries = [
            "CREATE VECTOR INDEX title_embeddings IF NOT EXISTS FOR (p:Paper) ON (p.title_embeddings) OPTIONS {indexConfig: {`vector.dimensions`: 768, `vector.similarity_function`: 'cosine'}}",
            "CREATE VECTOR INDEX abstract_embeddings IF NOT EXISTS FOR (p:Paper) ON (p.abstract_embeddings) OPTIONS {indexConfig: {`vector.dimensions`: 768, `vector.similarity_function`: 'cosine'}}"
        ]

        # Cypher query to add the properties to all Paper nodes
        update_query = """
        MATCH (p:Paper)
        WHERE p.title_embeddings IS NULL OR p.abstract_embeddings IS NULL
        SET p.title_embeddings = [], p.abstract_embeddings = []
        RETURN count(p) as updated_nodes
        """

        try:
            with self.driver.session(database=self.database) as session:
                # Create the vector indexes
                for query in index_queries:
                    print(f"Executing: {query}")
                    session.run(query)
                print("Successfully created or verified vector indexes.")

                # Update the nodes
                print("Updating Paper nodes to add new embedding properties...")
                result = session.run(update_query)
                summary = result.single()
                updated_count = summary["updated_nodes"] if summary else 0
                print(f"Successfully updated {updated_count} 'Paper' nodes.")

        except Exception as e:
            print(f"An error occurred during the update process: {e}")

if __name__ == "__main__":
    # --- Configuration ---
    # It's recommended to use environment variables for credentials.
    # Create a .env file in the same directory with these variables:
    # NEO4J_URI=bolt://localhost:7687
    # NEO4J_USER=neo4j
    # NEO4J_PASSWORD=your_password
    # NEO4J_DATABASE=neo4j

    NEO4J_URI="neo4j+s://388f7f3e.databases.neo4j.io"
    NEO4J_USER="388f7f3e"
    NEO4J_PASSWORD="Zci5nlY_Gj6XdmJGBV0XNuaTeg0U-_7bdcd_Xc07ktE"
    NEO4J_DATABASE="388f7f3e"

    # NEO4J_URI = os.getenv("NEO4J_URI", "bolt://localhost:7687")
    # NEO4J_USER = os.getenv("NEO4J_USER", "neo4j")
    # NEO4J_PASSWORD = os.getenv("NEO4J_PASSWORD")
    # NEO4J_DATABASE = os.getenv("NEO4J_DATABASE", "neo4j")

    if not NEO4J_PASSWORD:
        print("Error: NEO4J_PASSWORD environment variable not set.")
    else:
        try:
            # Initialize the updater and connect to the database
            updater = Neo4jUpdater(NEO4J_URI, NEO4J_USER, NEO4J_PASSWORD, NEO4J_DATABASE)

            # Add the new properties to all Paper nodes
            updater.add_embedding_properties()

        except Exception as e:
            print(f"An error occurred: {e}")

        finally:
            # Ensure the connection is closed
            if 'updater' in locals() and updater:
                updater.close()
