import numpy as np
from neo4j import GraphDatabase
from typing import List, Dict, Any, Optional, Union, Tuple
import logging
import torch
from transformers import AutoTokenizer, AutoModel

class VectorSearchManager:
    """Manages vector search operations using Neo4j vector index for title and abstract embeddings."""
    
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
                        'similarity_score': record['score'],
                        'embedding_type': 'abstract'
                    })
                
                return papers
        except Exception as e:
            self.logger.error(f"Vector similarity search for abstracts failed: {e}")
            return []
    
    def search_similar_titles(self, query_text: str, limit: int = None) -> List[Dict[str, Any]]:
        """
        Search for papers with similar titles using vector similarity search.
        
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
          'paper_title_embedding_index',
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
                        'similarity_score': record['score'],
                        'embedding_type': 'title'
                    })
                
                return papers
        except Exception as e:
            self.logger.error(f"Vector similarity search for titles failed: {e}")
            return []
            
    def find_related_papers(self, pmid: str, limit: int = None, embedding_type: str = "abstract") -> List[Dict[str, Any]]:
        """
        Find papers related to a given paper by PMID using vector similarity.
        
        Args:
            pmid: PMID of the paper to find related papers for
            limit: Maximum number of results to return (default: self.top_k)
            embedding_type: Type of embedding to use for similarity ('abstract', 'title', or 'combined')
            
        Returns:
            List of related papers with similarity scores
        """
        if not limit:
            limit = self.top_k
            
        # Choose the appropriate embedding and index based on embedding_type
        if embedding_type.lower() == "title":
            embedding_field = "title_embedding"
            index_name = "paper_title_embedding_index"
        elif embedding_type.lower() == "combined":
            # For combined search, we'll do both and merge results
            abstract_results = self.find_related_papers(pmid, limit * 2, "abstract")
            title_results = self.find_related_papers(pmid, limit * 2, "title")
            
            # Merge results with weights (favoring abstracts slightly as they contain more information)
            return self._merge_search_results(abstract_results, title_results, limit, abstract_weight=0.6)
        else:  # Default to abstract
            embedding_field = "abstract_embedding"
            index_name = "paper_abstract_embedding_index"
        
        # Get related papers by vector similarity
        query = f"""
        MATCH (p:Paper {{pmid: $pmid}})
        WITH p
        CALL db.index.vector.queryNodes(
          '{index_name}',
          $k,
          p.{embedding_field}
        ) YIELD node, score
        WHERE node <> p  // Exclude the original paper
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
                        'similarity_score': record['score'],
                        'embedding_type': embedding_type
                    })
                
                return papers
        except Exception as e:
            self.logger.error(f"Related papers search failed for {embedding_type} embeddings: {e}")
            return []
            
    def _merge_search_results(self, abstract_results: List[Dict[str, Any]], title_results: List[Dict[str, Any]], 
                          limit: int, abstract_weight: float = 0.6) -> List[Dict[str, Any]]:
        """
        Merge results from title and abstract searches with weighted scores.
        
        Args:
            abstract_results: Results from abstract similarity search
            title_results: Results from title similarity search
            limit: Maximum number of results to return
            abstract_weight: Weight to give abstract scores (title weight = 1 - abstract_weight)
            
        Returns:
            Combined list of papers sorted by weighted score
        """
        # Create a dictionary to store combined results by PMID
        combined_papers = {}
        title_weight = 1.0 - abstract_weight
        
        # Process abstract results
        for paper in abstract_results:
            pmid = paper['pmid']
            combined_papers[pmid] = {
                'pmid': pmid,
                'title': paper['title'],
                'abstract': paper['abstract'],
                'abstract_score': paper['similarity_score'],
                'title_score': 0.0,
                'combined_score': abstract_weight * paper['similarity_score']
            }
        
        # Process title results and combine with abstract results
        for paper in title_results:
            pmid = paper['pmid']
            if pmid in combined_papers:
                # Update existing paper with title score
                combined_papers[pmid]['title_score'] = paper['similarity_score']
                combined_papers[pmid]['combined_score'] += title_weight * paper['similarity_score']
            else:
                # Add new paper
                combined_papers[pmid] = {
                    'pmid': pmid,
                    'title': paper['title'],
                    'abstract': paper['abstract'],
                    'abstract_score': 0.0,
                    'title_score': paper['similarity_score'],
                    'combined_score': title_weight * paper['similarity_score']
                }
        
        # Convert to list and sort by combined score
        merged_results = list(combined_papers.values())
        merged_results.sort(key=lambda x: x['combined_score'], reverse=True)
        
        # Format the final result
        final_results = []
        for paper in merged_results[:limit]:
            final_results.append({
                'pmid': paper['pmid'],
                'title': paper['title'],
                'abstract': paper['abstract'],
                'title_score': paper['title_score'],
                'abstract_score': paper['abstract_score'],
                'similarity_score': paper['combined_score'],
                'embedding_type': 'combined'
            })
        
        return final_results
    
    def search_combined(self, query_text: str, limit: int = None, abstract_weight: float = 0.6) -> List[Dict[str, Any]]:
        """
        Search using both title and abstract embeddings with weighted combination of scores.
        
        Args:
            query_text: Text to search for similar papers
            limit: Maximum number of results to return (default: self.top_k)
            abstract_weight: Weight to give abstract scores (title weight = 1 - abstract_weight)
            
        Returns:
            List of papers with combined similarity scores
        """
        if not limit:
            limit = self.top_k
        
        # Get results from both embedding types
        abstract_results = self.search_similar_abstracts(query_text, limit * 2)
        title_results = self.search_similar_titles(query_text, limit * 2)
        
        # Merge results with weights
        return self._merge_search_results(abstract_results, title_results, limit, abstract_weight)
    
    def hybrid_search(self, query_text: str, keywords: List[str] = None, mesh_terms: List[str] = None, 
                     limit: int = None, embedding_type: str = "abstract") -> List[Dict[str, Any]]:
        """
        Perform hybrid search combining vector similarity with keyword/MeSH term filters.
        
        Args:
            query_text: Text to search for similar papers
            keywords: Optional list of keywords to filter by
            mesh_terms: Optional list of MeSH terms to filter by
            limit: Maximum number of results to return (default: self.top_k)
            embedding_type: Type of embedding to use ('abstract', 'title', or 'combined')
            
        Returns:
            List of papers with similarity scores
        """
        if not limit:
            limit = self.top_k
            
        # For combined search, do hybrid search on both and merge results
        if embedding_type.lower() == "combined":
            # Get results from both embedding types with double limit
            abstract_results = self.hybrid_search(query_text, keywords, mesh_terms, limit * 2, "abstract")
            title_results = self.hybrid_search(query_text, keywords, mesh_terms, limit * 2, "title")
            
            # Merge results with weights
            return self._merge_search_results(abstract_results, title_results, limit)
            
        # Choose the appropriate index based on embedding_type
        index_name = "paper_abstract_embedding_index" if embedding_type.lower() != "title" else "paper_title_embedding_index"
        
        # Generate embedding for query text
        query_embedding = self._generate_embedding(query_text)
        
        # Build query based on provided filters
        base_query = f"""
        CALL db.index.vector.queryNodes(
          '{index_name}',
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
                        'similarity_score': record['score'],
                        'embedding_type': embedding_type
                    })
                
                return papers
        except Exception as e:
            self.logger.error(f"Hybrid search failed for {embedding_type} embeddings: {e}")
            return []
    
    def close(self):
        """Close Neo4j connection."""
        if self.driver:
            self.driver.close()
        self.logger.info("Vector search manager connection closed")
