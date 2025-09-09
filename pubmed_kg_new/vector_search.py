import numpy as np
from neo4j import GraphDatabase
from typing import List, Dict, Any, Optional
import logging
import torch
from transformers import AutoTokenizer, AutoModel

class VectorSearchManager:
    """Manages vector search operations using Neo4j vector index."""
    
    def __init__(self, neo4j_uri: str, neo4j_user: str, neo4j_password: str, neo4j_database: str,
                 model_name: str = "microsoft/BiomedNLP-BiomedBERT-base-uncased-abstract-fulltext",
                 max_seq_length: int = 512,
                 embedding_dimension: int = 768,
                 device: str = "cpu",
                 top_k: int = 10):
        """Initialize vector search manager."""
        self.driver = GraphDatabase.driver(neo4j_uri, auth=(neo4j_user, neo4j_password))
        self.database = neo4j_database
        self.logger = logging.getLogger("vector_search")
        self.top_k = top_k
        
        # Initialize the embedding model
        self.device = torch.device(device)
        self.tokenizer = AutoTokenizer.from_pretrained(model_name)
        self.model = AutoModel.from_pretrained(model_name)
        self.model.to(self.device)
        self.max_seq_length = max_seq_length
        self.embedding_dimension = embedding_dimension
        
    def _generate_embedding(self, text: str) -> List[float]:
        """Generate embedding for the input text."""
        try:
            # Tokenize input
            encoded_input = self.tokenizer(
                text, 
                padding="max_length",
                truncation=True,
                max_length=self.max_seq_length, 
                return_tensors='pt'
            )
            
            # Move tensors to the same device as model
            for key in encoded_input:
                encoded_input[key] = encoded_input[key].to(self.device)
            
            # Get model output (without gradient calculation for inference)
            with torch.no_grad():
                model_output = self.model(**encoded_input)
            
            # Use CLS token embedding as the sentence representation
            embeddings = model_output.last_hidden_state[:, 0, :]
            
            # Convert to list for database storage
            embedding_list = embeddings.squeeze().cpu().numpy().tolist()
            
            return embedding_list
        except Exception as e:
            self.logger.error(f"Error generating embedding: {e}")
            # Return zeros as fallback
            return [0.0] * self.embedding_dimension

    def search_similar_abstracts(self, query_text: str, limit: int = None) -> List[Dict[str, Any]]:
        """
        Search for papers with similar abstracts using vector similarity search.
        
        Args:
            query_text: Text to search for similar papers
            limit: Maximum number of results to return (default: self.top_k)
            
        Returns:
            List of papers with similarity scores
        """
        if not limit:
            limit = self.top_k
            
        # Generate embedding for query text
        query_embedding = self._generate_embedding(query_text)
        
        # Execute vector similarity search
        query = """
        CALL db.index.vector.queryNodes(
          'paper_abstract_embedding_index',
          $k,
          $query_embedding
        ) YIELD node, score
        RETURN node.pmid AS pmid, node.title AS title, node.abstract AS abstract, score
        ORDER BY score DESC
        LIMIT $limit
        """
        
        try:
            with self.driver.session(database=self.database) as session:
                result = session.run(
                    query, 
                    {"k": self.top_k, "query_embedding": query_embedding, "limit": limit}
                )
                
                papers = []
                for record in result:
                    papers.append({
                        'pmid': record['pmid'],
                        'title': record['title'],
                        'abstract': record['abstract'][:200] + "..." if record['abstract'] and len(record['abstract']) > 200 else record['abstract'],
                        'similarity_score': record['score']
                    })
                
                return papers
        except Exception as e:
            self.logger.error(f"Vector search failed: {e}")
            return []
    
    def find_related_papers(self, pmid: str, limit: int = None) -> List[Dict[str, Any]]:
        """
        Find papers related to a given paper by PMID using vector similarity.
        
        Args:
            pmid: PMID of the paper to find related papers for
            limit: Maximum number of results to return (default: self.top_k)
            
        Returns:
            List of related papers with similarity scores
        """
        if not limit:
            limit = self.top_k
            
        query = """
        MATCH (source:Paper {pmid: $pmid})
        WHERE source.abstract_embeddings IS NOT NULL
        
        CALL db.index.vector.queryNodes(
          'paper_abstract_embedding_index',
          $k,
          source.abstract_embeddings
        ) YIELD node, score
        
        WHERE node.pmid <> $pmid  // Exclude the source paper
        
        RETURN node.pmid AS pmid, node.title AS title, node.abstract AS abstract, score
        ORDER BY score DESC
        LIMIT $limit
        """
        
        try:
            with self.driver.session(database=self.database) as session:
                result = session.run(
                    query, 
                    {"pmid": pmid, "k": self.top_k, "limit": limit}
                )
                
                papers = []
                for record in result:
                    papers.append({
                        'pmid': record['pmid'],
                        'title': record['title'],
                        'abstract': record['abstract'][:200] + "..." if record['abstract'] and len(record['abstract']) > 200 else record['abstract'],
                        'similarity_score': record['score']
                    })
                
                return papers
        except Exception as e:
            self.logger.error(f"Related papers search failed: {e}")
            return []
            
    def hybrid_search(self, query_text: str, keywords: List[str] = None, mesh_terms: List[str] = None, 
                     limit: int = None) -> List[Dict[str, Any]]:
        """
        Perform hybrid search combining vector similarity with keyword/MeSH term filters.
        
        Args:
            query_text: Text to search for similar papers
            keywords: Optional list of keywords to filter by
            mesh_terms: Optional list of MeSH terms to filter by
            limit: Maximum number of results to return (default: self.top_k)
            
        Returns:
            List of papers with similarity scores
        """
        if not limit:
            limit = self.top_k
            
        # Generate embedding for query text
        query_embedding = self._generate_embedding(query_text)
        
        # Build query based on provided filters
        base_query = """
        CALL db.index.vector.queryNodes(
          'paper_abstract_embedding_index',
          $k,
          $query_embedding
        ) YIELD node, score
        """
        
        filters = []
        if keywords and len(keywords) > 0:
            filters.append("""
            WITH node, score
            MATCH (node)-[:HAS_KEYWORD]->(k:Keyword)
            WHERE k.keyword IN $keywords
            """)
            
        if mesh_terms and len(mesh_terms) > 0:
            filters.append("""
            WITH node, score
            MATCH (node)-[:HAS_MESH_TERM]->(m:MeshTerm)
            WHERE m.term IN $mesh_terms
            """)
            
        return_query = """
        WITH node, score
        RETURN node.pmid AS pmid, node.title AS title, node.abstract AS abstract, score
        ORDER BY score DESC
        LIMIT $limit
        """
        
        full_query = base_query + " ".join(filters) + return_query
        
        try:
            with self.driver.session(database=self.database) as session:
                result = session.run(
                    full_query, 
                    {
                        "k": self.top_k, 
                        "query_embedding": query_embedding, 
                        "keywords": keywords if keywords else [],
                        "mesh_terms": mesh_terms if mesh_terms else [],
                        "limit": limit
                    }
                )
                
                papers = []
                for record in result:
                    papers.append({
                        'pmid': record['pmid'],
                        'title': record['title'],
                        'abstract': record['abstract'][:200] + "..." if record['abstract'] and len(record['abstract']) > 200 else record['abstract'],
                        'similarity_score': record['score']
                    })
                
                return papers
        except Exception as e:
            self.logger.error(f"Hybrid search failed: {e}")
            return []
    
    def close(self):
        """Close Neo4j connection."""
        if self.driver:
            self.driver.close()
        self.logger.info("Vector search manager connection closed")
