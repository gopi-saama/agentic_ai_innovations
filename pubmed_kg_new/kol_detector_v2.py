# kol_detector_v2.py
"""
KOL Detection System V2 - PubMed Knowledge Graph Query Functions
============================================================================
Version 2 incorporates vector-based contextual search, pre-calculated GDS
metrics for performance, and a more sophisticated, dynamic scoring model.
"""

from neo4j import GraphDatabase
import numpy as np
from typing import Dict, List
import logging
from datetime import datetime
import json
import os

# Import the SentenceEmbedder from our custom module
from sentence_embedder import SentenceEmbedder

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def load_config(config_path: str = None) -> Dict:
    """
    Load configuration from the specified JSON file
    """
    if config_path is None:
        # Default to config.json in the same directory
        current_dir = os.path.dirname(os.path.abspath(__file__))
        config_path = os.path.join(current_dir, "config.json")
    
    try:
        with open(config_path, 'r') as f:
            config = json.load(f)
        logger.info(f"Configuration loaded from {config_path}")
        return config
    except Exception as e:
        logger.error(f"Failed to load configuration: {e}")
        return {}

class KOLDetectorV2:
    """
    V2 of the KOLDetector, focusing on context-aware and efficient analysis.
    Assumes GDS metrics (pageRankScore, collaboratorCount) exist on Author nodes.
    """

    def __init__(self, config_path: str = None, uri: str = None, user: str = None, password: str = None, database: str = None):
        # Load configuration from file
        self.config = load_config(config_path)
        
        # Use provided parameters if given, otherwise use config values
        self.uri = uri or self.config.get("neo4j", {}).get("uri", "neo4j://127.0.0.1:7687")
        self.user = user or self.config.get("neo4j", {}).get("username", "neo4j")
        
        # Try to get password from environment variable first for security
        env_password = os.environ.get("NEO4J_PASSWORD")
        self.password = password or env_password or self.config.get("neo4j", {}).get("password", "")
        
        # Use provided database name or get from config
        self.database = database or self.config.get("neo4j", {}).get("database", "pubmedkg")
        
        # Connect to Neo4j
        self.driver = GraphDatabase.driver(self.uri, auth=(self.user, self.password))
        logger.info(f"Connected to Neo4j database '{self.database}' at {self.uri}")

    def close(self):
        self.driver.close()
        logger.info("Database connection closed")

    def execute_query(self, query: str, parameters: Dict = None) -> List[Dict]:
        with self.driver.session(database=self.database) as session:
            try:
                result = session.run(query, parameters or {})
                return [record.data() for record in result]
            except Exception as e:
                logger.error(f"Query execution failed: {e}")
                logger.error(f"Query: {query}")
                logger.error(f"Database: {self.database}")
                return []

    # =====================================
    # PHASE 1: CONTEXTUAL ANALYSIS (NEW)
    # =====================================

    def find_relevant_papers_by_vector(self, author_name: str, study_embedding: List[float], limit: int = 50) -> List[Dict]:
        """
        Finds an author's papers most similar to a study description using vector search.
        This is the new entry point for any contextual analysis.
        """
        # NOTE: The index name 'abstract_embeddings' must match the one you created in Neo4j.
        query = """
        MATCH (a:Author {name: $author_name})-[:AUTHORED]->(p:Paper)
        CALL db.index.vector.queryNodes('abstract_embeddings', $limit, $study_embedding) YIELD node, score
        WHERE elementId(node) = elementId(p) AND p.pubdate IS NOT NULL
        RETURN p.pmid AS pmid,
               p.title AS title,
               p.pubdate AS pubdate,
               score
        ORDER BY score DESC
        LIMIT $limit
        """
        params = {"author_name": author_name, "study_embedding": study_embedding, "limit": limit}
        return self.execute_query(query, params)

    # =====================================
    # PHASE 2: EFFICIENT METRIC CALCULATION (REVISED)
    # =====================================

    def get_collaboration_metrics_v2(self, author_name: str) -> List[Dict]:
        """
        V2: Gets collaboration metrics by reading pre-calculated GDS properties.
        This is extremely fast compared to the original pattern matching query.
        """
        query = """
        MATCH (a:Author {name: $author_name})
        RETURN a.name as author_name,
               COALESCE(a.collaboratorCount, 0) as unique_collaborators,
               COALESCE(a.pageRankScore, 0.15) as page_rank_score
        """
        return self.execute_query(query, {"author_name": author_name})

    def get_citation_metrics_for_papers(self, pmid_list: List[str]) -> List[Dict]:
        """
        Calculates citation count specifically for a list of relevant papers.
        """
        if not pmid_list:
            return [{'total_citations_on_relevant_papers': 0}]

        query = """
        MATCH (p:Paper)
        WHERE p.pmid IN $pmid_list
        OPTIONAL MATCH (p)<-[:CITES]-(citing_paper:Paper)
        RETURN COUNT(citing_paper) as total_citations_on_relevant_papers
        """
        return self.execute_query(query, {"pmid_list": pmid_list})

    def get_h_index(self, author_name: str) -> List[Dict]:
        """Calculates H-index. This query remains complex but is a standard metric."""
        query = """
        MATCH (a:Author {name: $author_name})-[:AUTHORED]->(p:Paper)
        OPTIONAL MATCH (p)<-[:CITES]-(citing:Paper)
        WITH p, COUNT(citing) as citation_count
        ORDER BY citation_count DESC
        WITH COLLECT(citation_count) as citations
        WITH citations, [i IN range(0, size(citations)-1) WHERE citations[i] >= i+1] as h_papers
        RETURN COALESCE(size(h_papers), 0) as h_index
        """
        return self.execute_query(query, {"author_name": author_name})

    def _calculate_recency_score(self, paper_dates: List[str]) -> float:
        """
        Calculates a recency score (0-100).
        Papers in the last 2 years get max points, with a decay for older papers.
        """
        if not paper_dates:
            return 0.0

        current_year = datetime.now().year
        total_score = 0.0
        for date_str in paper_dates:
            try:
                year = int(date_str.split('-')[0])
                age = current_year - year
                if age <= 2:
                    score = 1.0
                elif age <= 5:
                    score = 0.7
                elif age <= 10:
                    score = 0.4
                else:
                    score = 0.1
                total_score += score
            except (ValueError, IndexError):
                continue
        
        # Normalize score based on number of papers, capped at 100
        normalized_score = (total_score / len(paper_dates)) * 100
        return min(normalized_score, 100.0)

    # =====================================
    # PHASE 3: THE V2 KOL SCORE (NEW)
    # =====================================
    
    def calculate_kol_score_v2(self, author_name: str, study_embedding: List[float], weights: Dict = None) -> Dict:
        """
        V2: Calculates a comprehensive, context-aware KOL score.
        """
        if weights is None:
            weights = {
                'relevance': 0.30,      # Avg. vector score of top papers
                'recency': 0.20,        # Are they currently active in this field?
                'impact': 0.25,         # Citations on these relevant papers
                'influence': 0.15,      # Overall influence (PageRank)
                'network': 0.10         # Size of their network (Collaborator count)
            }

        # 1. Find papers relevant to the study
        relevant_papers = self.find_relevant_papers_by_vector(author_name, study_embedding)
        if not relevant_papers:
            return {"author_name": author_name, "kol_score": 0.0, "reason": "No relevant publications found."}

        # 2. Calculate Relevance Score
        avg_relevance_score = np.mean([p['score'] for p in relevant_papers])

        # 3. Calculate Recency Score
        paper_dates = [p['pubdate'] for p in relevant_papers]
        recency_score = self._calculate_recency_score(paper_dates)

        # 4. Calculate Impact Score (Citations on relevant work)
        relevant_pmids = [p['pmid'] for p in relevant_papers]
        citation_data = self.get_citation_metrics_for_papers(relevant_pmids)
        citations_on_relevant = citation_data[0]['total_citations_on_relevant_papers']
        # Normalize impact: score of 100 if > 500 citations on relevant papers
        impact_score = min((citations_on_relevant / 500.0) * 100, 100.0)

        # 5. Get GDS-based Influence and Network scores
        gds_metrics = self.get_collaboration_metrics_v2(author_name)
        page_rank = gds_metrics[0]['page_rank_score'] if gds_metrics else 0.15
        collaborators = gds_metrics[0]['unique_collaborators'] if gds_metrics else 0
        # Normalize influence: score of 100 if PageRank > 5.0 (high)
        influence_score = min((page_rank / 5.0) * 100, 100.0)
        # Normalize network: score of 100 if > 100 collaborators
        network_score = min((collaborators / 100.0) * 100, 100.0)

        # 6. Calculate final weighted KOL score
        kol_score = (
            (avg_relevance_score * 100 * weights['relevance']) +
            (recency_score * weights['recency']) +
            (impact_score * weights['impact']) +
            (influence_score * weights['influence']) +
            (network_score * weights['network'])
        )
        
        # For the report
        h_index_data = self.get_h_index(author_name)
        h_index = h_index_data[0]['h_index'] if h_index_data else 0

        return {
            "author_name": author_name,
            "kol_score": round(kol_score, 2),
            "contributing_metrics": {
                "relevance_score": round(avg_relevance_score * 100, 2),
                "recency_score": round(recency_score, 2),
                "impact_score": round(impact_score, 2),
                "influence_score": round(influence_score, 2),
                "network_score": round(network_score, 2)
            },
            "supporting_data": {
                "relevant_papers_found": len(relevant_papers),
                "citations_on_relevant_papers": citations_on_relevant,
                "overall_h_index": h_index,
                "unique_collaborators": collaborators
            }
        }

    # =====================================
    # PHASE 4: SMARTER SIMILAR AUTHOR FINDER (NEW)
    # =====================================

    def find_similar_authors_v2(self, author_name: str, study_embedding: List[float], limit: int = 10) -> List[Dict]:
        """
        V2: Finds similar authors based on shared expertise in the relevant
        subject area, ranked by their influence (PageRank).
        """
        # First, find the top MeSH terms for the target author's relevant papers
        query_mesh = """
        MATCH (a:Author {name: $author_name})-[:AUTHORED]->(p:Paper)
        CALL db.index.vector.queryNodes('abstract_embeddings', 20, $study_embedding) YIELD node
        WHERE elementId(node) = elementId(p)
        WITH p
        MATCH (p)-[:HAS_MESH_TERM]->(m:MeshTerm)
        RETURN m.term as term, COUNT(m) as frequency
        ORDER BY frequency DESC
        LIMIT 10
        """
        params = {"author_name": author_name, "study_embedding": study_embedding}
        mesh_results = self.execute_query(query_mesh, params)
        if not mesh_results:
            return []
        
        top_mesh_terms = [r['term'] for r in mesh_results]

        # Now, find other authors who publish on these terms and rank by PageRank
        query_similar = """
        MATCH (m:MeshTerm)<-[:HAS_MESH_TERM]-(p:Paper)<-[:AUTHORED]-(other:Author)
        WHERE m.term IN $top_mesh_terms AND other.name <> $author_name
        WITH other, COUNT(DISTINCT m) as shared_mesh_count
        // We rank by the pre-calculated PageRank score for performance and quality
        RETURN other.name as similar_author,
               other.pageRankScore as influence_score,
               shared_mesh_count
        ORDER BY influence_score DESC, shared_mesh_count DESC
        LIMIT $limit
        """
        params = {
            "author_name": author_name,
            "top_mesh_terms": top_mesh_terms,
            "limit": limit
        }
        return self.execute_query(query_similar, params)


# =====================================
# EXAMPLE USAGE
# =====================================
if __name__ == "__main__":
    # Create detector using values from config.json
    detector = KOLDetectorV2()
    
    # Initialize the embedding model from SentenceEmbedder
    embedding_model = SentenceEmbedder()

    try:
        author_to_assess = "Gaurav Gupta"
        study_description = """ """

        # 1. Generate the embedding for the study description
        # This part requires an actual embedding model. We'll use a random vector for demonstration.
        # In a real application, you would do this:
        study_embedding = embedding_model.encode(study_description)

        print(f"\n=== V2 KOL ASSESSMENT FOR '{author_to_assess}' ===")
        print(f"Context: '{study_description[:80]}...'")

        # 2. Calculate the context-aware KOL score
        kol_assessment = detector.calculate_kol_score_v2(author_to_assess, study_embedding)
        print("\n--- KOL Score V2 Results ---")
        import json
        print(json.dumps(kol_assessment, indent=2))

        # 3. Find similar, influential authors
        print(f"\n--- Finding Similar & Influential Authors ---")
        similar_authors = detector.find_similar_authors_v2(author_to_assess, study_embedding, limit=5)
        print(json.dumps(similar_authors, indent=2))

    finally:
        detector.close()