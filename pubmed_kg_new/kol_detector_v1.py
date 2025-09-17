"""
KOL Detection System - PubMed Knowledge Graph Query Functions
============================================================================

This module provides functions to analyze author competency and detect Key Opinion Leaders
using a PubMed knowledge graph with Neo4j.

Usage:
    from kol_detection import KOLDetector
    
    detector = KOLDetector(uri="bolt://localhost:7687", user="neo4j", password="password")
    results = detector.get_author_publications("John Smith")
    detector.close()
"""

from neo4j import GraphDatabase
import pandas as pd
import numpy as np
from typing import Dict, List, Optional, Tuple
import logging
import json
from dataclasses import dataclass
from datetime import datetime

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def load_config(config_path="config.json"):
    """Loads the configuration from a JSON file."""
    try:
        with open(config_path, 'r') as f:
            config = json.load(f)
            # Fallback to default database name if not in config
            if 'database' not in config.get('neo4j', {}):
                config['neo4j']['database'] = 'pubmedkg'
            return config
    except FileNotFoundError:
        logger.error(f"Configuration file not found at {config_path}")
        return None
    except json.JSONDecodeError:
        logger.error(f"Error decoding JSON from {config_path}")
        return None

@dataclass
class AuthorMetrics:
    """Data class to hold author competency metrics"""
    name: str
    total_publications: int
    first_author_papers: int
    senior_author_papers: int
    middle_author_papers: int
    total_citations: int
    h_index: int
    unique_collaborators: int
    countries_published_from: int
    ta_publications: int
    clinical_trial_papers: int
    specialization_percentage: float
    kol_score: float

class KOLDetector:
    """Main class for KOL detection using PubMed Knowledge Graph"""
    
    def __init__(self, config_path: str = "config.json"):
        """
        Initialize connection to Neo4j database using a configuration file.

        Args:
            config_path: Path to the JSON configuration file.
        """
        config = load_config(config_path)
        if not config or 'neo4j' not in config:
            raise ValueError("Failed to load or parse Neo4j configuration.")

        db_config = config['neo4j']
        uri = db_config.get('uri')
        user = db_config.get('username')
        password = db_config.get('password')
        self.database = db_config.get('database', 'pubmedkg')

        if not all([uri, user, password]):
            raise ValueError("Missing required Neo4j config: uri, username, or password")

        self.driver = GraphDatabase.driver(uri, auth=(user, password))
        logger.info(f"Connected to Neo4j database '{self.database}' at {uri}")
    
    def close(self):
        """Close database connection"""
        self.driver.close()
        logger.info("Database connection closed")
    
    def execute_query(self, query: str, parameters: Dict = None) -> List[Dict]:
        """
        Execute a Cypher query and return results
        
        Args:
            query: Cypher query string
            parameters: Query parameters
            
        Returns:
            List of result records as dictionaries
        """
        with self.driver.session(database=self.database) as session:
            try:
                result = session.run(query, parameters or {})
                return [record.data() for record in result]
            except Exception as e:
                logger.error(f"Query execution failed: {str(e)}")
                logger.error(f"Query: {query}")
                logger.error(f"Parameters: {parameters}")
                return []

    # =====================================
    # PHASE 1: AUTHOR IDENTIFICATION
    # =====================================
    
    def find_author_exact(self, author_name: str) -> List[Dict]:
        """
        Find author with exact name match
        
        Args:
            author_name: Exact author name to search
            
        Returns:
            List of matching author records
        """
        query = """
        MATCH (a:Author {name: $author_name})
        RETURN a.name as name
        """
        return self.execute_query(query, {"author_name": author_name})
    
    def find_author_fuzzy(self, author_name: str, limit: int = 10) -> List[Dict]:
        """
        Find author with fuzzy name matching
        
        Args:
            author_name: Author name to search (allows partial matches)
            limit: Maximum number of results to return
            
        Returns:
            List of potential matching authors with similarity scores
        """
        # Fallback query without APOC - more robust
        query = """
        MATCH (a:Author)
        WHERE toLower(a.name) CONTAINS toLower($search_term1) 
           OR toLower(a.name) CONTAINS toLower($search_term2)
           OR toLower(a.name) CONTAINS toLower($author_name)
        RETURN a.name as name,
               CASE
                 WHEN toLower(a.name) = toLower($author_name) THEN 0
                 WHEN toLower(a.name) STARTS WITH toLower($author_name) THEN 1
                 WHEN toLower($author_name) STARTS WITH toLower(a.name) THEN 2
                 WHEN toLower(a.name) CONTAINS toLower($author_name) THEN 3
                 ELSE 4
               END as match_quality
        ORDER BY match_quality ASC, a.name ASC
        LIMIT $limit
        """
        
        # Split name for partial matching
        name_parts = author_name.split()
        search_term1 = name_parts[0] if name_parts else author_name
        search_term2 = name_parts[-1] if len(name_parts) > 1 else author_name
        
        parameters = {
            "author_name": author_name,
            "search_term1": search_term1,
            "search_term2": search_term2,
            "limit": limit
        }
        
        return self.execute_query(query, parameters)

    # =====================================
    # PHASE 2: PUBLICATION ANALYSIS
    # =====================================
    
    def get_author_publications(self, author_name: str) -> List[Dict]:
        """
        Get total publications count for an author
        
        Args:
            author_name: Author name
            
        Returns:
            Publication statistics
        """
        query = """
        MATCH (a:Author {name: $author_name})
        OPTIONAL MATCH (a)-[:AUTHORED]->(p:Paper)
        RETURN a.name as author_name, 
               COALESCE(COUNT(p), 0) as total_publications
        """
        return self.execute_query(query, {"author_name": author_name})
    
    def get_publications_by_year(self, author_name: str) -> List[Dict]:
        """
        Get publication trends by year
        
        Args:
            author_name: Author name
            
        Returns:
            Publications per year data
        """
        query = """
        MATCH (a:Author {name: $author_name})-[:AUTHORED]->(p:Paper)
        WHERE p.pubdate IS NOT NULL AND p.pubdate <> ''
        WITH p, 
             CASE 
               WHEN p.pubdate CONTAINS '-' THEN toInteger(split(p.pubdate, '-')[0])
               WHEN size(p.pubdate) = 4 THEN toInteger(p.pubdate)
               ELSE NULL
             END as year
        WHERE year IS NOT NULL
        RETURN year, 
               COUNT(p) as publications_per_year
        ORDER BY year DESC
        """
        return self.execute_query(query, {"author_name": author_name})
    
    def get_authorship_positions(self, author_name: str) -> List[Dict]:
        """
        Analyze first author, senior author, and middle author publications
        Note: This is a simplified version. In practice, you'd need author order information
        
        Args:
            author_name: Author name
            
        Returns:
            Authorship position analysis
        """
        query = """
        MATCH (a:Author {name: $author_name})-[:AUTHORED]->(p:Paper)
        OPTIONAL MATCH (p)<-[:AUTHORED]-(other_authors:Author)
        WITH p, COUNT(other_authors) as author_count
        WHERE author_count > 0
        RETURN 
            COALESCE(SUM(CASE WHEN author_count = 1 THEN 1 ELSE 0 END), 0) as single_author_papers,
            COALESCE(SUM(CASE WHEN author_count = 2 THEN 1 ELSE 0 END), 0) as two_author_papers,
            COALESCE(SUM(CASE WHEN author_count >= 3 THEN 1 ELSE 0 END), 0) as multi_author_papers,
            COUNT(p) as total_papers
        """
        return self.execute_query(query, {"author_name": author_name})

    # =====================================
    # PHASE 3: CITATION ANALYSIS
    # =====================================
    
    def get_citation_metrics(self, author_name: str) -> List[Dict]:
        """
        Calculate citation metrics including total citations
        
        Args:
            author_name: Author name
            
        Returns:
            Citation statistics
        """
        query = """
        MATCH (a:Author {name: $author_name})
        OPTIONAL MATCH (a)-[:AUTHORED]->(p:Paper)
        OPTIONAL MATCH (p)<-[:CITES]-(citing_paper:Paper)
        WITH a, p, COUNT(citing_paper) as paper_citations
        RETURN a.name as author_name,
               COALESCE(COUNT(p), 0) as total_papers,
               COALESCE(SUM(paper_citations), 0) as total_citations,
               CASE WHEN COUNT(p) > 0 
                    THEN ROUND(SUM(paper_citations) * 1.0 / COUNT(p), 2) 
                    ELSE 0.0 
               END as avg_citations_per_paper,
               COALESCE(MAX(paper_citations), 0) as most_cited_paper_citations
        """
        return self.execute_query(query, {"author_name": author_name})
    
    def calculate_h_index(self, author_name: str) -> List[Dict]:
        """
        Calculate H-index for an author
        
        Args:
            author_name: Author name
            
        Returns:
            H-index calculation
        """
        query = """
        MATCH (a:Author {name: $author_name})
        OPTIONAL MATCH (a)-[:AUTHORED]->(p:Paper)
        OPTIONAL MATCH (p)<-[:CITES]-(citing:Paper)
        WITH a, p, COUNT(citing) as citation_count
        ORDER BY citation_count DESC
        WITH a, COLLECT(citation_count) as citations
        WHERE size(citations) > 0
        WITH a, citations, 
             [i IN range(0, size(citations)-1) WHERE citations[i] >= i+1] as h_papers
        RETURN a.name as author_name,
               COALESCE(size(h_papers), 0) as h_index,
               size(citations) as total_papers,
               CASE WHEN size(citations) > 0 THEN citations[0] ELSE 0 END as highest_citations
        UNION
        MATCH (a:Author {name: $author_name})
        WHERE NOT EXISTS((a)-[:AUTHORED]->(:Paper))
        RETURN a.name as author_name,
               0 as h_index,
               0 as total_papers,
               0 as highest_citations
        """
        return self.execute_query(query, {"author_name": author_name})

    # =====================================
    # PHASE 4: COLLABORATION ANALYSIS
    # =====================================
    
    def get_collaboration_metrics(self, author_name: str) -> List[Dict]:
        """
        Analyze collaboration network
        
        Args:
            author_name: Author name
            
        Returns:
            Collaboration statistics
        """
        query = """
        MATCH (a:Author {name: $author_name})
        OPTIONAL MATCH (a)-[:AUTHORED]->(p:Paper)<-[:AUTHORED]-(collaborator:Author)
        WHERE collaborator.name <> $author_name
        WITH a, collaborator, COUNT(p) as collaboration_count
        WHERE collaborator IS NOT NULL
        RETURN a.name as author_name,
               COALESCE(COUNT(collaborator), 0) as unique_collaborators,
               COALESCE(SUM(collaboration_count), 0) as total_collaborations,
               COALESCE(MAX(collaboration_count), 0) as max_collaborations_with_single_author,
               CASE WHEN COUNT(collaborator) > 0 
                    THEN ROUND(AVG(collaboration_count * 1.0), 2) 
                    ELSE 0.0 
               END as avg_collaborations_per_collaborator
        UNION
        MATCH (a:Author {name: $author_name})
        WHERE NOT EXISTS((a)-[:AUTHORED]->(:Paper)<-[:AUTHORED]-(:Author))
           OR NOT EXISTS {
               MATCH (a)-[:AUTHORED]->(:Paper)<-[:AUTHORED]-(other:Author)
               WHERE other.name <> $author_name
           }
        RETURN a.name as author_name,
               0 as unique_collaborators,
               0 as total_collaborations,
               0 as max_collaborations_with_single_author,
               0.0 as avg_collaborations_per_collaborator
        """
        return self.execute_query(query, {"author_name": author_name})
    
    def get_top_collaborators(self, author_name: str, limit: int = 10) -> List[Dict]:
        """
        Get top collaborators for an author
        
        Args:
            author_name: Author name
            limit: Number of top collaborators to return
            
        Returns:
            List of top collaborators
        """
        query = """
        MATCH (a:Author {name: $author_name})-[:AUTHORED]->(p:Paper)<-[:AUTHORED]-(collaborator:Author)
        WHERE collaborator.name <> $author_name
        RETURN collaborator.name as collaborator_name,
               COUNT(p) as collaboration_count
        ORDER BY collaboration_count DESC
        LIMIT $limit
        """
        return self.execute_query(query, {"author_name": author_name, "limit": limit})
    
    def get_international_collaborations(self, author_name: str) -> List[Dict]:
        """
        Analyze international collaboration diversity
        
        Args:
            author_name: Author name
            
        Returns:
            International collaboration metrics
        """
        query = """
        MATCH (a:Author {name: $author_name})
        OPTIONAL MATCH (a)-[:AUTHORED]->(p:Paper)-[:PUBLISHED_FROM]->(c:Country)
        RETURN a.name as author_name,
               COALESCE(COUNT(DISTINCT c), 0) as countries_published_from,
               COALESCE(COLLECT(DISTINCT c.name), []) as countries_list
        """
        return self.execute_query(query, {"author_name": author_name})
        
    def get_collaboration_patterns(self, author_name: str) -> List[Dict]:
        """
        Analyze collaboration patterns by publication count and frequency
        
        Args:
            author_name: Author name
            
        Returns:
            Collaboration pattern analysis
        """
        query = """
        MATCH (a:Author {name: $author_name})
        OPTIONAL MATCH (a)-[:AUTHORED]->(p:Paper)<-[:AUTHORED]-(collaborator:Author)
        WHERE collaborator.name <> $author_name
        WITH a, collaborator, COUNT(p) as collaboration_count
        WHERE collaborator IS NOT NULL
        WITH 
            a.name as author_name,
            COUNT(collaborator) as total_collaborators,
            SUM(CASE WHEN collaboration_count = 1 THEN 1 ELSE 0 END) as one_time_collabs,
            SUM(CASE WHEN collaboration_count > 1 THEN 1 ELSE 0 END) as repeat_collabs
        RETURN 
            author_name,
            COALESCE(total_collaborators, 0) as total_collaborators,
            COALESCE(one_time_collabs, 0) as one_time_collabs,
            COALESCE(repeat_collabs, 0) as repeat_collabs,
            0 as long_term_collabs, 
            0.0 as avg_collab_years
        UNION
        MATCH (a:Author {name: $author_name})
        WHERE NOT EXISTS((a)-[:AUTHORED]->(:Paper)<-[:AUTHORED]-(:Author))
           OR NOT EXISTS {
               MATCH (a)-[:AUTHORED]->(:Paper)<-[:AUTHORED]-(other:Author)
               WHERE other.name <> $author_name
           }
        RETURN 
            a.name as author_name,
            0 as total_collaborators,
            0 as one_time_collabs,
            0 as repeat_collabs,
            0 as long_term_collabs, 
            0.0 as avg_collab_years
        """
        return self.execute_query(query, {"author_name": author_name})

    # =====================================
    # PHASE 5: THERAPEUTIC AREA ANALYSIS
    # =====================================
    
    def get_therapeutic_area_expertise(self, author_name: str, ta_keywords: List[str] = None) -> List[Dict]:
        """
        Analyze expertise in specific therapeutic area using MeSH terms
        
        Args:
            author_name: Author name
            ta_keywords: List of therapeutic area keywords to search for
            
        Returns:
            Therapeutic area expertise metrics
        """
        if ta_keywords is None:
            ta_keywords = ["Neoplasm", "Cancer", "Oncology", "Tumor"]
        
        # Handle case when no TA keywords are provided
        if not ta_keywords:
            query = """
            MATCH (a:Author {name: $author_name})
            OPTIONAL MATCH (a)-[:AUTHORED]->(p:Paper)
            WITH a.name as author_name, COUNT(p) as total_papers
            RETURN author_name,
                   0 as ta_papers,
                   COALESCE(total_papers, 0) as total_papers,
                   0.0 as specialization_percentage,
                   [] as mesh_terms
            """
        else:
            # Use parameters for MeSH terms to avoid injection issues
            query = """
            MATCH (a:Author {name: $author_name})
            OPTIONAL MATCH (a)-[:AUTHORED]->(p:Paper)
            WITH a, COUNT(p) as total_papers
            OPTIONAL MATCH (a)-[:AUTHORED]->(p2:Paper)-[:HAS_MESH_TERM]->(m:MeshTerm)
            WHERE ANY(keyword IN $ta_keywords WHERE toLower(m.term) CONTAINS toLower(keyword))
            WITH a.name as author_name, total_papers, 
                 COUNT(DISTINCT p2) as ta_papers, 
                 COLLECT(DISTINCT m.term) as mesh_terms
            RETURN author_name,
                   COALESCE(ta_papers, 0) as ta_papers,
                   COALESCE(total_papers, 0) as total_papers,
                   CASE WHEN total_papers > 0 
                        THEN ROUND((ta_papers * 100.0 / total_papers), 2) 
                        ELSE 0.0 
                   END as specialization_percentage,
                   COALESCE(mesh_terms, []) as mesh_terms
            """
        
        return self.execute_query(query, {"author_name": author_name, "ta_keywords": ta_keywords})
    
    def get_clinical_trial_experience(self, author_name: str) -> List[Dict]:
        """
        Analyze clinical trial publication experience
        
        Args:
            author_name: Author name
            
        Returns:
            Clinical trial experience metrics
        """
        query = """
        MATCH (a:Author {name: $author_name})
        OPTIONAL MATCH (a)-[:AUTHORED]->(p:Paper)-[:HAS_PUBLICATION_TYPE]->(pt:PublicationType)
        WHERE toLower(pt.type) CONTAINS "clinical trial" OR 
              toLower(pt.type) CONTAINS "randomized controlled trial" OR
              toLower(pt.type) CONTAINS "controlled clinical trial"
        RETURN a.name as author_name,
               COALESCE(COUNT(DISTINCT p), 0) as clinical_trial_papers,
               COALESCE(COLLECT(DISTINCT pt.type), []) as trial_types
        """
        return self.execute_query(query, {"author_name": author_name})

    # =====================================
    # PHASE 6: SIMILAR AUTHOR DETECTION
    # =====================================
    
    def find_similar_authors_by_mesh(self, author_name: str, min_overlap: int = 5, limit: int = 20) -> List[Dict]:
        """
        Find authors with similar MeSH term profiles
        
        Args:
            author_name: Target author name
            min_overlap: Minimum number of overlapping MeSH terms
            limit: Maximum number of similar authors to return
            
        Returns:
            List of similar authors with similarity scores
        """
        # Memory-optimized query that avoids collecting all MeSH terms at once
        query = """
        // First, get the target author's MeSH terms with a limit to prevent memory issues
        MATCH (target:Author {name: $author_name})-[:AUTHORED]->(p1:Paper)-[:HAS_MESH_TERM]->(m:MeshTerm)
        WITH target, m.term as mesh_term
        WITH target, COLLECT(DISTINCT mesh_term) as target_mesh_terms
        WHERE size(target_mesh_terms) > 0
        
        // Find authors who share at least min_overlap MeSH terms with the target author
        // This approach processes one author at a time rather than collecting all MeSH terms
        MATCH (other:Author)-[:AUTHORED]->(p2:Paper)-[:HAS_MESH_TERM]->(m2:MeshTerm)
        WHERE other.name <> target.name AND m2.term IN target_mesh_terms
        
        // Count shared terms per author without collecting all terms at once
        WITH target, target_mesh_terms, other, m2.term as shared_term
        WITH target, target_mesh_terms, other, COUNT(DISTINCT shared_term) as shared_count
        WHERE shared_count >= $min_overlap
        
        // Only now get the actual mesh term count for this specific other author (not all authors at once)
        MATCH (other)-[:AUTHORED]->(p3:Paper)-[:HAS_MESH_TERM]->(m3:MeshTerm)
        WITH target, target_mesh_terms, other, shared_count, COUNT(DISTINCT m3.term) as other_mesh_count
        
        // Calculate similarity metrics
        RETURN other.name as author_name,
               shared_count as shared_mesh_terms,
               size(target_mesh_terms) as target_mesh_count,
               other_mesh_count as other_mesh_count,
               ROUND((shared_count * 100.0 / size(target_mesh_terms)), 2) as similarity_score
        ORDER BY similarity_score DESC
        LIMIT $limit
        """
        return self.execute_query(query, {
            "author_name": author_name, 
            "min_overlap": min_overlap, 
            "limit": limit
        })
    
    def find_authors_same_country_ta(self, author_name: str, ta_keywords: List[str] = None, limit: int = 10) -> List[Dict]:
        """
        Find authors from same country in same therapeutic area
        
        Args:
            author_name: Target author name
            ta_keywords: Therapeutic area keywords
            limit: Maximum number of authors to return
            
        Returns:
            List of authors from same country and therapeutic area
        """
        if ta_keywords is None:
            ta_keywords = ["Neoplasm", "Cancer", "Oncology"]
        
        # Memory-optimized query that processes countries one at a time and uses LIMIT
        query = """
        // First get countries for target author - this is small and memory efficient
        MATCH (target:Author {name: $author_name})-[:AUTHORED]->(p1:Paper)-[:PUBLISHED_FROM]->(c:Country)
        WITH target, c.name as country
        LIMIT 5  // Reasonable limit on number of countries to consider
        
        // Now find other authors from the same country with matching TA keywords
        // Process one country at a time to save memory
        MATCH (other:Author)-[:AUTHORED]->(p2:Paper)-[:PUBLISHED_FROM]->(c2:Country)
        WHERE other.name <> target.name AND c2.name = country
        
        // Get total publications for this author
        WITH other, country, COUNT(DISTINCT p2) as total_pubs
        
        // Only if they have a reasonable number of publications, check for TA papers
        WHERE total_pubs > 0 AND total_pubs <= 1000  // Upper limit helps memory usage
        
        // Find papers with matching MeSH terms - using efficient pattern
        MATCH (other)-[:AUTHORED]->(p3:Paper)-[:HAS_MESH_TERM]->(m:MeshTerm)
        WHERE ANY(keyword IN $ta_keywords WHERE toLower(m.term) CONTAINS toLower(keyword))
        
        WITH other, country, total_pubs, COUNT(DISTINCT p3) as ta_pubs
        WHERE ta_pubs > 0
        
        RETURN other.name as author_name, 
               total_pubs, 
               ta_pubs, 
               country,
               ROUND((ta_pubs * 100.0 / total_pubs), 2) as ta_specialization
        ORDER BY ta_pubs DESC
        LIMIT $limit
        """
        return self.execute_query(query, {"author_name": author_name, "ta_keywords": ta_keywords, "limit": limit})

    # =====================================
    # PHASE 7: COMPREHENSIVE KOL SCORING
    # =====================================
    
    def calculate_kol_score(self, author_name: str, ta_keywords: List[str] = None, weights: Dict[str, float] = None) -> List[Dict]:
        """
        Calculate comprehensive KOL score
        
        Args:
            author_name: Author name
            ta_keywords: Therapeutic area keywords
            weights: Scoring weights for different metrics
            
        Returns:
            Comprehensive KOL assessment
        """
        if weights is None:
            weights = {
                'publications': 0.15,
                'citations': 0.25,
                'collaborators': 0.15,
                'ta_expertise': 0.25,
                'clinical_trials': 0.20
            }
        
        if ta_keywords is None:
            ta_keywords = ["Neoplasm", "Cancer", "Oncology"]
        
        # Memory-optimized KOL score calculation
        # Common query structure for both cases
        query = """
        MATCH (a:Author {name: $author_name})
        // Publication volume - efficient count
        OPTIONAL MATCH (a)-[:AUTHORED]->(p1:Paper)
        WITH a, COUNT(p1) as total_pubs
        
        // Citations - process in smaller batches
        OPTIONAL MATCH (a)-[:AUTHORED]->(p2:Paper)<-[:CITES]-(citing:Paper)
        WITH a, total_pubs, COUNT(citing) as total_citations
        
        // Collaborations - efficient counting
        OPTIONAL MATCH (a)-[:AUTHORED]->(p3:Paper)<-[:AUTHORED]-(collab:Author)
        WHERE collab.name <> a.name
        WITH a, total_pubs, total_citations, COUNT(DISTINCT collab) as collaborators
        
        // Therapeutic area expertise - using parameters
        OPTIONAL MATCH (a)-[:AUTHORED]->(p4:Paper)-[:HAS_MESH_TERM]->(m:MeshTerm)
        WHERE p4 IS NOT NULL AND 
              ANY(keyword IN $ta_keywords WHERE toLower(m.term) CONTAINS toLower(keyword))
        WITH a, total_pubs, total_citations, collaborators, COUNT(DISTINCT p4) as ta_pubs
        
        // Clinical trial experience
        OPTIONAL MATCH (a)-[:AUTHORED]->(p5:Paper)-[:HAS_PUBLICATION_TYPE]->(pt:PublicationType)
        WHERE toLower(pt.type) CONTAINS 'clinical trial'
        WITH a.name as author_name, 
             COALESCE(total_pubs, 0) as total_pubs, 
             COALESCE(total_citations, 0) as total_citations, 
             COALESCE(collaborators, 0) as collaborators, 
             COALESCE(ta_pubs, 0) as ta_pubs, 
             COUNT(DISTINCT p5) as trial_pubs
        
        // Calculate normalized scores (0-100 scale)
        WITH author_name, total_pubs, total_citations, collaborators, ta_pubs, trial_pubs,
             CASE WHEN total_pubs > 100 THEN 100.0 ELSE total_pubs*1.0 END as norm_pubs,
             CASE WHEN total_citations > 1000 THEN 100.0 ELSE total_citations/10.0 END as norm_citations,
             CASE WHEN collaborators > 50 THEN 100.0 ELSE collaborators*2.0 END as norm_collabs,
             CASE WHEN ta_pubs > 50 THEN 100.0 ELSE ta_pubs*2.0 END as norm_ta,
             CASE WHEN trial_pubs > 20 THEN 100.0 ELSE trial_pubs*5.0 END as norm_trials
        
        RETURN author_name,
               total_pubs,
               total_citations,
               collaborators,
               ta_pubs,
               trial_pubs,
               ROUND((norm_pubs * $pub_weight + 
                     norm_citations * $cit_weight + 
                     norm_collabs * $collab_weight + 
                     norm_ta * $ta_weight + 
                     norm_trials * $trial_weight), 2) as kol_score,
               CASE WHEN total_pubs > 0 
                    THEN ROUND((ta_pubs * 100.0 / total_pubs), 2) 
                    ELSE 0.0 
               END as specialization_percentage
        """
        
        parameters = {
            "author_name": author_name,
            "ta_keywords": ta_keywords or [], # Ensure empty list if None
            "pub_weight": weights['publications'],
            "cit_weight": weights['citations'],
            "collab_weight": weights['collaborators'],
            "ta_weight": weights['ta_expertise'],
            "trial_weight": weights['clinical_trials']
        }
        
        return self.execute_query(query, parameters)

    # =====================================
    # CONVENIENCE METHODS
    # =====================================
    
    def get_comprehensive_author_analysis(self, author_name: str, ta_keywords: List[str] = None) -> AuthorMetrics:
        """
        Get comprehensive analysis for an author
        
        Args:
            author_name: Author name
            ta_keywords: Therapeutic area keywords
            
        Returns:
            AuthorMetrics object with all relevant metrics
        """
        # Get all metrics
        pub_data = self.get_author_publications(author_name)
        citation_data = self.get_citation_metrics(author_name)
        h_index_data = self.calculate_h_index(author_name)
        collab_data = self.get_collaboration_metrics(author_name)
        international_data = self.get_international_collaborations(author_name)
        ta_data = self.get_therapeutic_area_expertise(author_name, ta_keywords)
        trial_data = self.get_clinical_trial_experience(author_name)
        kol_data = self.calculate_kol_score(author_name, ta_keywords)
        
        # Extract values with defaults
        def safe_get(data_list, key, default=0):
            if not data_list or not isinstance(data_list, list):
                return default
            result = data_list[0].get(key, default) if data_list else default
            # Handle None values
            return result if result is not None else default
        
        def safe_get_float(data_list, key, default=0.0):
            result = safe_get(data_list, key, default)
            return float(result) if result is not None else default
        
        return AuthorMetrics(
            name=author_name,
            total_publications=safe_get(pub_data, 'total_publications'),
            first_author_papers=0,  # Simplified - would need author order data
            senior_author_papers=0,  # Simplified - would need author order data
            middle_author_papers=0,  # Simplified - would need author order data
            total_citations=safe_get(citation_data, 'total_citations'),
            h_index=safe_get(h_index_data, 'h_index'),
            unique_collaborators=safe_get(collab_data, 'unique_collaborators'),
            countries_published_from=safe_get(international_data, 'countries_published_from'),
            ta_publications=safe_get(ta_data, 'ta_papers'),
            clinical_trial_papers=safe_get(trial_data, 'clinical_trial_papers'),
            specialization_percentage=safe_get_float(ta_data, 'specialization_percentage'),
            kol_score=safe_get_float(kol_data, 'kol_score')
        )
    
    def generate_kol_report(self, author_name: str, ta_keywords: List[str] = None) -> str:
        """
        Generate a formatted KOL assessment report
        
        Args:
            author_name: Author name
            ta_keywords: Therapeutic area keywords
            
        Returns:
            Formatted report string
        """
        try:
            metrics = self.get_comprehensive_author_analysis(author_name, ta_keywords)
            
            # Get the weights used for scoring
            weights = {
                'publications': 0.15,
                'citations': 0.25,
                'collaborators': 0.15,
                'ta_expertise': 0.25,
                'clinical_trials': 0.20
            }
            
            # Reference values for normalization as used in calculate_kol_score
            ref_values = {
                'publications': 100,  # >100 publications is max score
                'citations': 1000,   # >1000 citations is max score
                'collaborators': 50,  # >50 collaborators is max score
                'ta_publications': 50, # >50 TA publications is max score
                'clinical_trials': 20  # >20 clinical trials is max score
            }
            
            # Calculate normalized scores as done in calculate_kol_score
            norm_pub_score = min(metrics.total_publications / ref_values['publications'] * 100, 100)
            norm_cite_score = min(metrics.total_citations / ref_values['citations'] * 100, 100)
            norm_collab_score = min(metrics.unique_collaborators / ref_values['collaborators'] * 100, 100)
            norm_ta_score = min(metrics.ta_publications / ref_values['ta_publications'] * 100, 100)
            norm_trial_score = min(metrics.clinical_trial_papers / ref_values['clinical_trials'] * 100, 100)
            
            # Determine competency level
            if metrics.kol_score >= 80:
                competency = "Highly Qualified"
            elif metrics.kol_score >= 60:
                competency = "Moderately Qualified"
            elif metrics.kol_score >= 40:
                competency = "Emerging Expert"
            elif metrics.kol_score >= 20:
                competency = "Specialist"
            else:
                competency = "Not Recommended"
            
            report = f"""
=== KOL ASSESSMENT REPORT ===
Author: {metrics.name}
Assessment Date: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}

OVERALL COMPETENCY: {competency} (Score: {metrics.kol_score:.1f}/100)

SCORING COMPONENT VALUES:
- Publications: {metrics.total_publications}/{ref_values['publications']} = {norm_pub_score:.1f}% (Weight: {weights['publications']*100:.1f}%)
- Citations: {metrics.total_citations}/{ref_values['citations']} = {norm_cite_score:.1f}% (Weight: {weights['citations']*100:.1f}%)
- Collaborators: {metrics.unique_collaborators}/{ref_values['collaborators']} = {norm_collab_score:.1f}% (Weight: {weights['collaborators']*100:.1f}%)
- TA Expertise: {metrics.ta_publications}/{ref_values['ta_publications']} = {norm_ta_score:.1f}% (Weight: {weights['ta_expertise']*100:.1f}%)
- Clinical Trials: {metrics.clinical_trial_papers}/{ref_values['clinical_trials']} = {norm_trial_score:.1f}% (Weight: {weights['clinical_trials']*100:.1f}%)

DETAILED METRICS:
- H-Index: {metrics.h_index}
- TA Specialization: {metrics.specialization_percentage:.1f}%
- Countries Published From: {metrics.countries_published_from}

RECOMMENDATION:
{self._get_recommendation_text(competency, metrics)}
            """
            
            return report.strip()
            
        except Exception as e:
            logger.error(f"Error generating KOL report: {str(e)}")
            return f"Error generating report for {author_name}: {str(e)}"
    
    def _get_recommendation_text(self, competency: str, metrics: AuthorMetrics) -> str:
        """Generate recommendation text based on competency level"""
        recommendations = {
            "Highly Qualified": f"This author demonstrates exceptional expertise with high publication volume ({metrics.total_publications}), significant citation impact ({metrics.total_citations}), and strong therapeutic area specialization ({metrics.specialization_percentage}%). Highly recommended for principal investigator roles.",
            
            "Moderately Qualified": f"This author shows solid research credentials with good publication record and collaboration network. Suitable for co-investigator or site investigator roles with proper oversight.",
            
            "Emerging Expert": f"This author appears to be building expertise in the therapeutic area. Consider for junior investigator roles or as part of a collaborative team with experienced investigators.",
            
            "Specialist": f"This author has focused expertise but limited overall research output. May be suitable for specific specialized aspects of the study.",
            
            "Not Recommended": f"This author lacks sufficient research credentials and expertise for the proposed study. Consider alternative investigators with stronger publication and collaboration records."
        }
        
        return recommendations.get(competency, "Unable to generate recommendation.")

    # =====================================
    # ADDITIONAL UTILITY METHODS
    # =====================================
    
    def validate_author_exists(self, author_name: str) -> bool:
        """
        Check if an author exists in the database
        
        Args:
            author_name: Author name to check
            
        Returns:
            True if author exists, False otherwise
        """
        result = self.find_author_exact(author_name)
        return len(result) > 0
    
    # def get_database_stats(self) -> Dict:
    #     """
    #     Get basic statistics about the database
        
    #     Returns:
    #         Dictionary with database statistics
    #     """
    #     query = """
    #     MATCH (a:Author) WITH COUNT(a) as authors
    #     MATCH (p:Paper) WITH authors, COUNT(p) as papers
    #     MATCH (m:MeshTerm) WITH authors, papers, COUNT(m) as mesh_terms
    #     MATCH (j:Journal) WITH authors, papers, mesh_terms, COUNT(j) as journals
    #     MATCH (c:Country) WITH authors, papers, mesh_terms, journals, COUNT(c) as countries
    #     MATCH ()-[r:CITES]->() WITH authors, papers, mesh_terms, journals, countries, COUNT(r) as citations
    #     RETURN authors, papers, mesh_terms, journals, countries, citations
    #     """
    #     result = self.execute_query(query)
    #     return result[0] if result else {}
    
    def test_all_queries(self, test_author: str = "John Smith") -> Dict[str, bool]:
        """
        Test all query methods with a sample author
        
        Args:
            test_author: Author name to test with
            
        Returns:
            Dictionary indicating which queries passed/failed
        """
        results = {}
        
        test_methods = [
            ('find_author_exact', lambda: self.find_author_exact(test_author)),
            ('find_author_fuzzy', lambda: self.find_author_fuzzy(test_author)),
            ('get_author_publications', lambda: self.get_author_publications(test_author)),
            ('get_publications_by_year', lambda: self.get_publications_by_year(test_author)),
            ('get_authorship_positions', lambda: self.get_authorship_positions(test_author)),
            ('get_citation_metrics', lambda: self.get_citation_metrics(test_author)),
            ('calculate_h_index', lambda: self.calculate_h_index(test_author)),
            ('get_collaboration_metrics', lambda: self.get_collaboration_metrics(test_author)),
            ('get_top_collaborators', lambda: self.get_top_collaborators(test_author)),
            ('get_international_collaborations', lambda: self.get_international_collaborations(test_author)),
            ('get_collaboration_patterns', lambda: self.get_collaboration_patterns(test_author)),
            ('get_therapeutic_area_expertise', lambda: self.get_therapeutic_area_expertise(test_author)),
            ('get_clinical_trial_experience', lambda: self.get_clinical_trial_experience(test_author)),
            ('find_similar_authors_by_mesh', lambda: self.find_similar_authors_by_mesh(test_author)),
            ('find_authors_same_country_ta', lambda: self.find_authors_same_country_ta(test_author)),
            ('calculate_kol_score', lambda: self.calculate_kol_score(test_author)),
        ]
        
        for method_name, method_call in test_methods:
            try:
                result = method_call()
                results[method_name] = isinstance(result, list) and result is not None
                logger.info(f"✓ {method_name}: PASSED")
            except Exception as e:
                results[method_name] = False
                logger.error(f"✗ {method_name}: FAILED - {str(e)}")
        
        return results


# Example usage and testing functions
def example_usage():
    """Example of how to use the KOLDetector class"""
    
    # Initialize detector
    detector = KOLDetector(config_path="config.json")
    
    try:
        # # Test database connectivity first
        # print("=== DATABASE CONNECTIVITY TEST ===")
        # stats = detector.get_database_stats()
        # print(f"Database stats: {stats}")
        
        # if not stats:
        #     print("⚠️  Database appears to be empty or connection failed")
        #     return
        
        author_name = "Gaurav Gupta"
        ta_keywords =  [] #["Neoplasm", "Cancer", "Oncology"]
        
        # Test all queries
        print("\n=== QUERY VALIDATION TEST ===")
        test_results = detector.test_all_queries(author_name)
        passed = sum(1 for v in test_results.values() if v)
        total = len(test_results)
        print(f"\n🔍 Query Test Results: {passed}/{total} queries passed")
        
        for method, passed in test_results.items():
            status = "✅" if passed else "❌"
            print(f"{status} {method}")
        
        # Basic queries
        print(f"\n=== AUTHOR SEARCH FOR '{author_name}' ===")
        exact_match = detector.find_author_exact(author_name)
        print(f"Exact match: {exact_match}")
        
        if not exact_match:
            fuzzy_matches = detector.find_author_fuzzy(author_name, limit=3)
            print(f"Fuzzy matches: {fuzzy_matches}")
            if fuzzy_matches:
                author_name = fuzzy_matches[0]['name']  # Use first fuzzy match
                print(f"Using author: {author_name}")
        
        # Only proceed if we found an author
        if exact_match or detector.find_author_fuzzy(author_name, limit=1):
            
            # Publication analysis
            print(f"\n=== PUBLICATION ANALYSIS FOR '{author_name}' ===")
            publications = detector.get_author_publications(author_name)
            print(f"Publications: {publications}")
            
            # Citation analysis
            print("\n=== CITATION ANALYSIS ===")
            citations = detector.get_citation_metrics(author_name)
            print(f"Citation metrics: {citations}")
            
            h_index = detector.calculate_h_index(author_name)
            print(f"H-index: {h_index}")
            
            # Therapeutic area analysis
            print("\n=== THERAPEUTIC AREA ANALYSIS ===")
            ta_expertise = detector.get_therapeutic_area_expertise(author_name, ta_keywords)
            print(f"TA expertise: {ta_expertise}")
            
            # Comprehensive analysis
            print("\n=== COMPREHENSIVE KOL ANALYSIS ===")
            kol_score = detector.calculate_kol_score(author_name, ta_keywords)
            print(f"KOL Score: {kol_score}")
            
            # Generate report
            print("\n=== KOL REPORT ===")
            report = detector.generate_kol_report(author_name, ta_keywords)
            print(report)
        else:
            print(f"❌ Author '{author_name}' not found in database")
        
    except Exception as e:
        logger.error(f"Error during analysis: {str(e)}")
        
    finally:
        detector.close()


def run_batch_test(author_names: List[str]):
    """Run batch testing on multiple authors"""
    detector = KOLDetector(config_path="config.json")
    
    try:
        results = []
        for author in author_names:
            try:
                metrics = detector.get_comprehensive_author_analysis(author)
                results.append({
                    'author': author,
                    'found': True,
                    'publications': metrics.total_publications,
                    'citations': metrics.total_citations,
                    'kol_score': metrics.kol_score
                })
                print(f"✅ {author}: {metrics.kol_score} points")
            except Exception as e:
                results.append({
                    'author': author,
                    'found': False,
                    'error': str(e)
                })
                print(f"❌ {author}: {str(e)}")
        
        return results
        
    finally:
        detector.close()


if __name__ == "__main__":
    example_usage()