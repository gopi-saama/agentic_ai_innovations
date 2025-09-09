from neo4j import GraphDatabase
from neo4j.exceptions import ServiceUnavailable, ClientError
from typing import List, Dict, Any, Optional
import logging
import hashlib
import threading
import os

class Neo4jManager:
    """Manages Neo4j database operations for PubMed knowledge graph."""
    
    def __init__(self, uri: str, user: str, password: str, database: str, max_connection_pool_size: int = 50, max_transaction_retry_time: float = 30.0):
        """Initialize Neo4j connection pool.
        
        Args:
            uri: Neo4j server URI
            user: Neo4j username
            password: Neo4j password
            database: Neo4j database name
            max_connection_pool_size: Maximum number of connections in the pool
            max_transaction_retry_time: Maximum time to retry failed transactions in seconds
        """
        try:
            # Check for empty password and try to get from environment variable
            if not password:
                env_password = os.environ.get("NEO4J_PASSWORD")
                if env_password:
                    password = env_password
                    logging.info("Using Neo4j password from environment variable")
                else:
                    logging.warning("No Neo4j password provided in config or environment variable NEO4J_PASSWORD")
            
            # Configure connection pooling
            self.driver = GraphDatabase.driver(
                uri, 
                auth=(user, password),
                max_connection_pool_size=max_connection_pool_size,
                max_transaction_retry_time=max_transaction_retry_time
            )
            self.database = database
            self._thread_local = threading.local()
            
            # Test connection
            with self.driver.session(database=database) as session:
                session.run("RETURN 1")
                
            logging.info(f"Connected to Neo4j database '{database}' at {uri} with connection pool size {max_connection_pool_size}")
        except Exception as e:
            logging.error(f"Failed to connect to Neo4j: {e}")
            raise
    
    def get_session(self):
        """Get a session from the connection pool.
        
        Each thread gets its own session from the pool. This allows for concurrent
        database operations without locks.
        
        Returns:
            A Neo4j session object from the connection pool.
        """
        # Get or create a session for the current thread
        if not hasattr(self._thread_local, 'session'):
            # Create a new session from the pool for this thread
            self._thread_local.session = self.driver.session(database=self.database)
            thread_id = threading.get_ident()
            logging.debug(f"Thread {thread_id}: Created new session from connection pool")
        return self._thread_local.session
        
    def create_constraints_and_indexes(self):
        """Create constraints and indexes for better performance."""
        constraints_and_indexes = [
            # Constraints for unique identifiers
            "CREATE CONSTRAINT paper_pmid IF NOT EXISTS FOR (p:Paper) REQUIRE p.pmid IS UNIQUE",
            "CREATE CONSTRAINT author_name IF NOT EXISTS FOR (a:Author) REQUIRE a.name IS UNIQUE",
            "CREATE CONSTRAINT mesh_id IF NOT EXISTS FOR (m:MeshTerm) REQUIRE m.mesh_id IS UNIQUE",
            "CREATE CONSTRAINT chemical_id IF NOT EXISTS FOR (c:Chemical) REQUIRE c.chemical_id IS UNIQUE",
            "CREATE CONSTRAINT keyword_text IF NOT EXISTS FOR (k:Keyword) REQUIRE k.keyword IS UNIQUE",
            "CREATE CONSTRAINT grant_id IF NOT EXISTS FOR (g:Grant) REQUIRE g.grant_id IS UNIQUE",
            "CREATE CONSTRAINT journal_id IF NOT EXISTS FOR (j:Journal) REQUIRE j.id IS UNIQUE",
            "CREATE CONSTRAINT country_name IF NOT EXISTS FOR (c:Country) REQUIRE c.name IS UNIQUE",
            "CREATE CONSTRAINT publication_type_id IF NOT EXISTS FOR (pt:PublicationType) REQUIRE pt.type_id IS UNIQUE",
            
            # Indexes for better query performance
            "CREATE INDEX paper_title IF NOT EXISTS FOR (p:Paper) ON (p.title)",
            "CREATE INDEX paper_pubdate IF NOT EXISTS FOR (p:Paper) ON (p.pubdate)",
            "CREATE INDEX author_name_idx IF NOT EXISTS FOR (a:Author) ON (a.name)",
            "CREATE INDEX mesh_term_idx IF NOT EXISTS FOR (m:MeshTerm) ON (m.term)",
            "CREATE INDEX journal_name_idx IF NOT EXISTS FOR (j:Journal) ON (j.name)"
        ]
        
        try:
            session = self.get_session()
            for constraint in constraints_and_indexes:
                try:
                    session.run(constraint)
                except Exception as e:
                    # Some constraints might already exist, which is fine
                    logging.debug(f"Constraint/Index creation note: {e}")
            logging.info("Neo4j constraints and indexes created successfully")
            
            # Create vector index for abstract embeddings
            self.create_vector_index()
            
        except Exception as e:
            logging.error(f"Failed to create constraints and indexes: {e}")
            raise
    
    def create_vector_index(self):
        """Create vector index for abstract embeddings to enable semantic search."""
        try:
            # Get embedding dimension from config - using 768 as default for BiomedBERT
            vector_dimension = 768
            
            query = """
            CREATE VECTOR INDEX paper_abstract_embedding_index IF NOT EXISTS 
            FOR (p:Paper) 
            ON p.abstract_embeddings
            OPTIONS {indexConfig: {
              `vector.dimensions`: $dimension,
              `vector.similarity_function`: 'cosine'
            }}
            """
            
            session = self.get_session()
            session.run(query, {"dimension": vector_dimension})
            logging.info("Created vector index for abstract embeddings")
            return True
        except Exception as e:
            logging.error(f"Failed to create vector index: {e}")
            return False
            
    def generate_node_id(self, text: str, prefix: str) -> str:
        """Generate deterministic ID for nodes."""
        if not text:
            return None
        return f"{prefix}_{hashlib.sha1(text.encode('utf-8')).hexdigest()[:10]}"
    
    def upsert_paper(self, paper_data: Dict[str, Any]) -> bool:
        """Upsert paper node into Neo4j."""
        try:
            query = """
            MERGE (p:Paper {pmid: $pmid})
            SET p.title = COALESCE($title, ''),
                p.abstract = COALESCE($abstract, ''),
                p.pubdate = COALESCE($pubdate, ''),
                p.doi = COALESCE($doi, ''),
                p.pages = COALESCE($pages, ''),
                p.issue = COALESCE($issue, ''),
                p.languages = COALESCE($languages, '')
            RETURN p.pmid as pmid
            """
            
            session = self.get_session()
            result = session.run(query, paper_data)
            record = result.single()
            if record:
                logging.debug(f"Upserted paper: {record['pmid']}")
                return True
            return False
        except Exception as e:
            thread_id = threading.get_ident()
            logging.error(f"Thread {thread_id}: Failed to upsert paper {paper_data.get('pmid')}: {e}")
            return False
    
    def upsert_authors_and_relationships(self, pmid: str, authors: List[str]) -> bool:
        """Upsert authors and create AUTHORED relationships."""
        if not authors:
            return True
        
        try:
            query = """
            MATCH (p:Paper {pmid: $pmid})
            UNWIND $authors as author_name
            MERGE (a:Author {name: author_name})
            MERGE (a)-[:AUTHORED]->(p)
            """
            
            session = self.get_session()
            session.run(query, {"pmid": pmid, "authors": authors})
            logging.debug(f"Upserted {len(authors)} authors for paper {pmid}")
            return True
        except Exception as e:
            thread_id = threading.get_ident()
            logging.error(f"Thread {thread_id}: Failed to upsert authors for paper {pmid}: {e}")
            return False
    
    def upsert_mesh_terms_and_relationships(self, pmid: str, mesh_terms: List[Dict[str, str]]) -> bool:
        """Upsert MeSH terms and create HAS_MESH_TERM relationships."""
        if not mesh_terms:
            return True
        
        try:
            query = """
            MATCH (p:Paper {pmid: $pmid})
            UNWIND $mesh_terms as mesh_data
            MERGE (m:MeshTerm {mesh_id: mesh_data.mesh_id})
            SET m.term = mesh_data.term,
                m.code = mesh_data.code
            MERGE (p)-[:HAS_MESH_TERM]->(m)
            """
            
            session = self.get_session()
            session.run(query, {"pmid": pmid, "mesh_terms": mesh_terms})
            logging.debug(f"Upserted {len(mesh_terms)} MeSH terms for paper {pmid}")
            return True
        except Exception as e:
            thread_id = threading.get_ident()
            logging.error(f"Thread {thread_id}: Failed to upsert MeSH terms for paper {pmid}: {e}")
            return False
    
    def upsert_keywords_and_relationships(self, pmid: str, keywords: List[str]) -> bool:
        """Upsert keywords and create HAS_KEYWORD relationships."""
        if not keywords:
            return True
        
        try:
            query = """
            MATCH (p:Paper {pmid: $pmid})
            UNWIND $keywords as keyword_text
            MERGE (k:Keyword {keyword: keyword_text})
            MERGE (p)-[:HAS_KEYWORD]->(k)
            """
            
            session = self.get_session()
            session.run(query, {"pmid": pmid, "keywords": keywords})
            logging.debug(f"Upserted {len(keywords)} keywords for paper {pmid}")
            return True
        except Exception as e:
            thread_id = threading.get_ident()
            logging.error(f"Thread {thread_id}: Failed to upsert keywords for paper {pmid}: {e}")
            return False
    
    def upsert_chemicals_and_relationships(self, pmid: str, chemicals: List[Dict[str, str]]) -> bool:
        """Upsert chemicals and create CONTAINS_CHEMICAL relationships."""
        if not chemicals:
            return True
        
        try:
            query = """
            MATCH (p:Paper {pmid: $pmid})
            UNWIND $chemicals as chemical_data
            MERGE (c:Chemical {chemical_id: chemical_data.chemical_id})
            SET c.name = chemical_data.name,
                c.code = chemical_data.code
            MERGE (p)-[:CONTAINS_CHEMICAL]->(c)
            """
            
            session = self.get_session()
            session.run(query, {"pmid": pmid, "chemicals": chemicals})
            logging.debug(f"Upserted {len(chemicals)} chemicals for paper {pmid}")
            return True
        except Exception as e:
            thread_id = threading.get_ident()
            logging.error(f"Thread {thread_id}: Failed to upsert chemicals for paper {pmid}: {e}")
            return False
    
    def upsert_publication_types_and_relationships(self, pmid: str, pub_types: List[Dict[str, str]]) -> bool:
        """Upsert publication types and create HAS_PUBLICATION_TYPE relationships."""
        if not pub_types:
            return True
        
        try:
            query = """
            MATCH (p:Paper {pmid: $pmid})
            UNWIND $pub_types as pub_type_data
            MERGE (pt:PublicationType {type_id: pub_type_data.type_id})
            SET pt.type = pub_type_data.type
            MERGE (p)-[:HAS_PUBLICATION_TYPE]->(pt)
            """
            
            session = self.get_session()
            session.run(query, {"pmid": pmid, "pub_types": pub_types})
            logging.debug(f"Upserted {len(pub_types)} publication types for paper {pmid}")
            return True
        except Exception as e:
            thread_id = threading.get_ident()
            logging.error(f"Thread {thread_id}: Failed to upsert publication types for paper {pmid}: {e}")
            return False
    
    def upsert_grants_and_relationships(self, pmid: str, grants: List[Dict[str, str]]) -> bool:
        """Upsert grants and create FUNDED_BY relationships."""
        if not grants:
            return True
        
        try:
            query = """
            MATCH (p:Paper {pmid: $pmid})
            UNWIND $grants as grant_data
            MERGE (g:Grant {grant_id: grant_data.grant_id})
            SET g.grant_acronym = grant_data.grant_acronym,
                g.agency = grant_data.agency
            MERGE (p)-[:FUNDED_BY]->(g)
            """
            
            session = self.get_session()
            session.run(query, {"pmid": pmid, "grants": grants})
            logging.debug(f"Upserted {len(grants)} grants for paper {pmid}")
            return True
        except Exception as e:
            thread_id = threading.get_ident()
            logging.error(f"Thread {thread_id}: Failed to upsert grants for paper {pmid}: {e}")
            return False
    
    def upsert_journal_and_relationship(self, pmid: str, journal_data: Dict[str, str]) -> bool:
        """Upsert journal and create PUBLISHED_IN relationship."""
        if not journal_data:
            logging.debug(f"No journal data provided for paper {pmid}")
            return True
            
        if not journal_data.get('id'):
            logging.warning(f"Missing journal ID for paper {pmid}, journal data: {journal_data}")
            return False
        
        try:
            query = """
            MATCH (p:Paper {pmid: $pmid})
            MERGE (j:Journal {id: $journal_id})
            SET j.name = $journal_name,
                j.nlm_unique_id = $nlm_unique_id,
                j.issn_linking = $issn_linking,
                j.medline_ta = $medline_ta
            MERGE (p)-[:PUBLISHED_IN]->(j)
            """
            
            session = self.get_session()
            result = session.run(query, {
                "pmid": pmid,
                "journal_id": journal_data.get('id'),
                "journal_name": journal_data.get('name'),
                "nlm_unique_id": journal_data.get('nlm_unique_id'),
                "issn_linking": journal_data.get('issn_linking'),
                "medline_ta": journal_data.get('medline_ta')
            })
            logging.debug(f"Upserted journal {journal_data.get('name')} (ID: {journal_data.get('id')}) for paper {pmid}")
            return True
        except Exception as e:
            thread_id = threading.get_ident()
            logging.error(f"Thread {thread_id}: Failed to upsert journal for paper {pmid}: {e}")
            return False
    
    def upsert_country_and_relationship(self, pmid: str, country_name: str) -> bool:
        """Upsert country and create PUBLISHED_FROM relationship."""
        if not country_name:
            return True
        
        try:
            query = """
            MATCH (p:Paper {pmid: $pmid})
            MERGE (c:Country {name: $country_name})
            MERGE (p)-[:PUBLISHED_FROM]->(c)
            """
            
            session = self.get_session()
            session.run(query, {"pmid": pmid, "country_name": country_name})
            logging.debug(f"Upserted country relationship for paper {pmid}")
            return True
        except Exception as e:
            thread_id = threading.get_ident()
            logging.error(f"Thread {thread_id}: Failed to upsert country relationship for paper {pmid}: {e}")
            return False
    
    def upsert_processed_paper(self, paper_data: Dict[str, Any]) -> bool:
        """Orchestrate the entire process of upserting a paper and its relationships."""
        pmid = paper_data.get('pmid')
        if not pmid:
            logging.error("Cannot upsert paper without PMID.")
            return False

        try:
            # Using a single transaction for all operations
            session = self.get_session()
            # Wrap operations in a transaction
            with session.begin_transaction() as tx:
                    # 1. Upsert Paper
                    paper_query = """
                    MERGE (p:Paper {pmid: $pmid})
                    SET p.title = COALESCE($title, ''),
                        p.abstract = COALESCE($abstract, ''),
                        p.pubdate = COALESCE($pubdate, ''),
                        p.doi = COALESCE($doi, ''),
                        p.pages = COALESCE($pages, ''),
                        p.issue = COALESCE($issue, ''),
                        p.languages = COALESCE($languages, '')
                    """
                    tx.run(paper_query, paper_data)

                    # 2. Upsert Authors
                    if paper_data.get('authors'):
                        author_names = [author['name'] for author in paper_data.get('authors', []) if 'name' in author]
                        author_query = """
                        MATCH (p:Paper {pmid: $pmid})
                        UNWIND $authors as author_name
                        MERGE (a:Author {name: author_name})
                        MERGE (a)-[:AUTHORED]->(p)
                        """
                        tx.run(author_query, {"pmid": pmid, "authors": author_names})

                    # 3. Upsert MeSH Terms
                    if paper_data.get('mesh_terms'):
                        mesh_query = """
                        MATCH (p:Paper {pmid: $pmid})
                        UNWIND $mesh_terms as mesh_data
                        MERGE (m:MeshTerm {mesh_id: mesh_data.mesh_id})
                        SET m.term = mesh_data.term,
                            m.code = mesh_data.code
                        MERGE (p)-[:HAS_MESH_TERM]->(m)
                        """
                        tx.run(mesh_query, {"pmid": pmid, "mesh_terms": paper_data['mesh_terms']})

                    # 4. Upsert Keywords
                    if paper_data.get('keywords'):
                        keyword_query = """
                        MATCH (p:Paper {pmid: $pmid})
                        UNWIND $keywords as keyword_text
                        MERGE (k:Keyword {keyword: keyword_text})
                        MERGE (p)-[:HAS_KEYWORD]->(k)
                        """
                        tx.run(keyword_query, {"pmid": pmid, "keywords": paper_data['keywords']})

                    # 5. Upsert Chemicals
                    if paper_data.get('chemicals'):
                        chemical_query = """
                        MATCH (p:Paper {pmid: $pmid})
                        UNWIND $chemicals as chemical_data
                        MERGE (c:Chemical {chemical_id: chemical_data.chemical_id})
                        SET c.name = chemical_data.name,
                            c.code = chemical_data.code
                        MERGE (p)-[:CONTAINS_CHEMICAL]->(c)
                        """
                        tx.run(chemical_query, {"pmid": pmid, "chemicals": paper_data['chemicals']})

                    # 6. Upsert Publication Types
                    if paper_data.get('publication_types'):
                        pub_type_query = """
                        MATCH (p:Paper {pmid: $pmid})
                        UNWIND $pub_types as pub_type_data
                        MERGE (pt:PublicationType {type_id: pub_type_data.type_id})
                        SET pt.type = pub_type_data.type
                        MERGE (p)-[:HAS_PUBLICATION_TYPE]->(pt)
                        """
                        tx.run(pub_type_query, {"pmid": pmid, "pub_types": paper_data['publication_types']})

                    # 7. Upsert Grants
                    if paper_data.get('grants'):
                        grant_query = """
                        MATCH (p:Paper {pmid: $pmid})
                        UNWIND $grants as grant_data
                        MERGE (g:Grant {grant_id: grant_data.grant_id})
                        SET g.grant_acronym = grant_data.grant_acronym,
                            g.agency = grant_data.agency
                        MERGE (p)-[:FUNDED_BY]->(g)
                        """
                        tx.run(grant_query, {"pmid": pmid, "grants": paper_data['grants']})

                    # 8. Upsert Journal
                    if paper_data.get('journal_info'):
                        journal_data = paper_data['journal_info']
                        if not journal_data.get('id'):
                            logging.warning(f"Missing journal ID for paper {pmid}, journal data: {journal_data}")
                        else:
                            journal_query = """
                            MATCH (p:Paper {pmid: $pmid})
                            MERGE (j:Journal {id: $journal_id})
                            SET j.name = $journal_name,
                                j.nlm_unique_id = $nlm_unique_id,
                                j.issn_linking = $issn_linking,
                                j.medline_ta = $medline_ta
                            MERGE (p)-[:PUBLISHED_IN]->(j)
                            """
                            tx.run(journal_query, {
                                "pmid": pmid,
                                "journal_id": journal_data.get('id'),
                                "journal_name": journal_data.get('name'),
                                "nlm_unique_id": journal_data.get('nlm_unique_id'),
                                "issn_linking": journal_data.get('issn_linking'),
                                "medline_ta": journal_data.get('medline_ta')
                            })
                            logging.debug(f"Transaction upserted journal {journal_data.get('name')} (ID: {journal_data.get('id')}) for paper {pmid}")
                        
                    # 9. Upsert Country
                    if paper_data.get('country'):
                        country_query = """
                        MATCH (p:Paper {pmid: $pmid})
                        MERGE (c:Country {name: $country_name})
                        MERGE (p)-[:PUBLISHED_FROM]->(c)
                        """
                        tx.run(country_query, {"pmid": pmid, "country_name": paper_data['country']})
                        
                    # 10. Upsert Citations
                    if paper_data.get('citations'):
                        citation_query = """
                        MATCH (citing:Paper {pmid: $pmid})
                        UNWIND $citations as citation_data
                        MERGE (cited:Paper {pmid: citation_data.cited_pmid})
                        MERGE (citing)-[r:CITES]->(cited)
                        SET r.citation_text = citation_data.citation_text
                        """
                        tx.run(citation_query, {"pmid": pmid, "citations": paper_data['citations']})

            logging.info(f"Successfully upserted paper {pmid} and its relationships.")
            return True
        except Exception as e:
            logging.error(f"Failed to execute transaction for paper {pmid}: {e}")
            return False

    def upsert_citations(self, citing_pmid: str, cited_pmids: List[Dict[str, str]]) -> bool:
        """Upsert citation relationships between papers."""
        if not cited_pmids:
            return True
        
        try:
            query = """
            MATCH (citing:Paper {pmid: $citing_pmid})
            UNWIND $citations as citation_data
            MERGE (cited:Paper {pmid: citation_data.cited_pmid})
            MERGE (citing)-[r:CITES]->(cited)
            SET r.citation_text = citation_data.citation_text
            """
            
            session = self.get_session()
            session.run(query, {"citing_pmid": citing_pmid, "citations": cited_pmids})
            logging.debug(f"Upserted {len(cited_pmids)} citations for paper {citing_pmid}")
            return True
        except Exception as e:
            thread_id = threading.get_ident()
            logging.error(f"Thread {thread_id}: Failed to upsert citations for paper {citing_pmid}: {e}")
            return False
    
    def get_paper_count(self) -> int:
        """Get total number of papers in the database."""
        try:
            session = self.get_session()
            result = session.run("MATCH (p:Paper) RETURN count(p) as count")
            record = result.single()
            return record['count'] if record else 0
        except Exception as e:
            thread_id = threading.get_ident()
            logging.error(f"Thread {thread_id}: Failed to get paper count: {e}")
            return 0
    
    def batch_upsert(self, paper_batch: List[Dict[str, Any]]) -> Dict[str, int]:
        """Upsert multiple papers and their relationships in a single transaction.
        
        Args:
            paper_batch: List of paper data dictionaries to insert
            
        Returns:
            Dictionary with counts of successful and failed operations
        """
        if not paper_batch:
            return {"success": 0, "failure": 0}
            
        results = {"success": 0, "failure": 0}
        
        try:
            # Using a single transaction for all operations
            session = self.get_session()
            # Wrap operations in a transaction
            with session.begin_transaction() as tx:
                    # Process each paper in the batch
                    for paper_data in paper_batch:
                        pmid = paper_data.get('pmid')
                        if not pmid:
                            results["failure"] += 1
                            logging.error("Cannot upsert paper without PMID.")
                            continue
                            
                        try:
                            # 1. Upsert Paper
                            paper_query = """
                            MERGE (p:Paper {pmid: $pmid})
                            SET p.title = COALESCE($title, ''),
                                p.abstract = COALESCE($abstract, ''),
                                p.pubdate = COALESCE($pubdate, ''),
                                p.doi = COALESCE($doi, ''),
                                p.pages = COALESCE($pages, ''),
                                p.issue = COALESCE($issue, ''),
                                p.languages = COALESCE($languages, '')
                            """
                            tx.run(paper_query, paper_data)
        
                            # 2. Upsert Authors
                            if paper_data.get('authors'):
                                author_names = [author['name'] for author in paper_data.get('authors', []) if 'name' in author]
                                author_query = """
                                MATCH (p:Paper {pmid: $pmid})
                                UNWIND $authors as author_name
                                MERGE (a:Author {name: author_name})
                                MERGE (a)-[:AUTHORED]->(p)
                                """
                                tx.run(author_query, {"pmid": pmid, "authors": author_names})
        
                            # 3. Upsert MeSH Terms
                            if paper_data.get('mesh_terms'):
                                mesh_query = """
                                MATCH (p:Paper {pmid: $pmid})
                                UNWIND $mesh_terms as mesh_data
                                MERGE (m:MeshTerm {mesh_id: mesh_data.mesh_id})
                                SET m.term = mesh_data.term,
                                    m.code = mesh_data.code
                                MERGE (p)-[:HAS_MESH_TERM]->(m)
                                """
                                tx.run(mesh_query, {"pmid": pmid, "mesh_terms": paper_data['mesh_terms']})
        
                            # 4. Upsert Keywords
                            if paper_data.get('keywords'):
                                keyword_query = """
                                MATCH (p:Paper {pmid: $pmid})
                                UNWIND $keywords as keyword_text
                                MERGE (k:Keyword {keyword: keyword_text})
                                MERGE (p)-[:HAS_KEYWORD]->(k)
                                """
                                tx.run(keyword_query, {"pmid": pmid, "keywords": paper_data['keywords']})
        
                            # 5. Upsert Chemicals
                            if paper_data.get('chemicals'):
                                chemical_query = """
                                MATCH (p:Paper {pmid: $pmid})
                                UNWIND $chemicals as chemical_data
                                MERGE (c:Chemical {chemical_id: chemical_data.chemical_id})
                                SET c.name = chemical_data.name,
                                    c.code = chemical_data.code
                                MERGE (p)-[:CONTAINS_CHEMICAL]->(c)
                                """
                                tx.run(chemical_query, {"pmid": pmid, "chemicals": paper_data['chemicals']})
        
                            # 6. Upsert Publication Types
                            if paper_data.get('publication_types'):
                                pub_type_query = """
                                MATCH (p:Paper {pmid: $pmid})
                                UNWIND $pub_types as pub_type_data
                                MERGE (pt:PublicationType {type_id: pub_type_data.type_id})
                                SET pt.type = pub_type_data.type
                                MERGE (p)-[:HAS_PUBLICATION_TYPE]->(pt)
                                """
                                tx.run(pub_type_query, {"pmid": pmid, "pub_types": paper_data['publication_types']})
        
                            # 7. Upsert Grants
                            if paper_data.get('grants'):
                                grant_query = """
                                MATCH (p:Paper {pmid: $pmid})
                                UNWIND $grants as grant_data
                                MERGE (g:Grant {grant_id: grant_data.grant_id})
                                SET g.grant_acronym = grant_data.grant_acronym,
                                    g.agency = grant_data.agency
                                MERGE (p)-[:FUNDED_BY]->(g)
                                """
                                tx.run(grant_query, {"pmid": pmid, "grants": paper_data['grants']})
        
                            # 8. Upsert Journal
                            if paper_data.get('journal_info'):
                                journal_data = paper_data['journal_info']
                                if not journal_data.get('id'):
                                    logging.warning(f"Missing journal ID for paper {pmid}, journal data: {journal_data}")
                                else:
                                    journal_query = """
                                    MATCH (p:Paper {pmid: $pmid})
                                    MERGE (j:Journal {id: $journal_id})
                                    SET j.name = $journal_name,
                                        j.nlm_unique_id = $nlm_unique_id,
                                        j.issn_linking = $issn_linking,
                                        j.medline_ta = $medline_ta
                                    MERGE (p)-[:PUBLISHED_IN]->(j)
                                    """
                                    tx.run(journal_query, {
                                        "pmid": pmid,
                                        "journal_id": journal_data.get('id'),
                                        "journal_name": journal_data.get('name'),
                                        "nlm_unique_id": journal_data.get('nlm_unique_id'),
                                        "issn_linking": journal_data.get('issn_linking'),
                                        "medline_ta": journal_data.get('medline_ta')
                                    })
                                    logging.debug(f"Batch upserted journal {journal_data.get('name')} (ID: {journal_data.get('id')}) for paper {pmid}")
                                
                            # 9. Upsert Country
                            if paper_data.get('country'):
                                country_query = """
                                MATCH (p:Paper {pmid: $pmid})
                                MERGE (c:Country {name: $country_name})
                                MERGE (p)-[:PUBLISHED_FROM]->(c)
                                """
                                tx.run(country_query, {"pmid": pmid, "country_name": paper_data['country']})
                                
                            # 10. Upsert Citations
                            if paper_data.get('citations'):
                                citation_query = """
                                MATCH (citing:Paper {pmid: $pmid})
                                UNWIND $citations as citation_data
                                MERGE (cited:Paper {pmid: citation_data.cited_pmid})
                                MERGE (citing)-[r:CITES]->(cited)
                                SET r.citation_text = citation_data.citation_text
                                """
                                tx.run(citation_query, {"pmid": pmid, "citations": paper_data['citations']})
                                
                            results["success"] += 1
                            
                        except Exception as e:
                            results["failure"] += 1
                            logging.error(f"Failed to upsert paper {pmid} in batch: {e}")
            
            logging.info(f"Batch upsert completed: {results['success']} successful, {results['failure']} failed")
            return results
            
        except Exception as e:
            # If the entire transaction failed
            logging.error(f"Failed to execute batch upsert transaction: {e}")
            results["failure"] = len(paper_batch)
            return results
    
    def close(self):
        """Close Neo4j connection."""
        if self.driver:
            self.driver.close()
        logging.info("Neo4j connection closed")
