import re
import hashlib
from typing import Dict, List, Any, Optional, Tuple
from datetime import datetime
import logging

class PubMedDataProcessor:
    """Processes and sanitizes PubMed data for database insertion."""
    
    def __init__(self):
        self.logger = logging.getLogger("pubmed_pipeline")
    
    def generate_mesh_id(self, term: str) -> str:
        """Generate a deterministic mesh_id from term if not provided."""
        if not term:
            return None
        return f"MeshTerm_{hashlib.sha1(term.encode('utf-8')).hexdigest()[:8].upper()}"
    
    def generate_chemical_id(self, name: str) -> str:
        """Generate a deterministic chemical_id from name if not provided."""
        if not name:
            return None
        return f"Chemical_{hashlib.sha1(name.encode('utf-8')).hexdigest()[:8].upper()}"
    
    def generate_publication_type_id(self, pub_type: str) -> str:
        """Generate a deterministic type_id from publication type if not provided."""
        if not pub_type:
            return None
        return f"PublicationType_{hashlib.sha1(pub_type.encode('utf-8')).hexdigest()[:8].upper()}"
    
    def clean_text(self, text: str) -> str:
        """Clean and normalize text data."""
        if not text or not isinstance(text, str):
            return ""
        
        text = re.sub(r'\s+', ' ', text.strip())
        text = text.replace('\x00', '')
        text = re.sub(r'[\x01-\x08\x0B\x0C\x0E-\x1F\x7F]', '', text)
        
        return text
    
    def parse_date(self, date_str: str) -> Optional[str]:
        """Parse various date formats to YYYY-MM-DD format."""
        if not date_str:
            return None
        
        patterns = [
            r'(\d{4})-(\d{1,2})-(\d{1,2})',
            r'(\d{4})/(\d{1,2})/(\d{1,2})',
            r'(\d{1,2})/(\d{1,2})/(\d{4})',
            r'(\d{4})\s+(\w+)\s+(\d{1,2})',
            r'(\d{4})',
        ]
        
        for pattern in patterns:
            match = re.search(pattern, str(date_str))
            if match:
                try:
                    if len(match.groups()) == 3:
                        if pattern == r'(\d{1,2})/(\d{1,2})/(\d{4})':
                            month, day, year = match.groups()
                            return f"{year}-{month.zfill(2)}-{day.zfill(2)}"
                        else:
                            year, month_or_name, day = match.groups()
                            if month_or_name.isdigit():
                                return f"{year}-{month_or_name.zfill(2)}-{day.zfill(2)}"
                            else:
                                month_map = {
                                    'jan': '01', 'feb': '02', 'mar': '03', 'apr': '04',
                                    'may': '05', 'jun': '06', 'jul': '07', 'aug': '08',
                                    'sep': '09', 'oct': '10', 'nov': '11', 'dec': '12'
                                }
                                month_num = month_map.get(month_or_name.lower()[:3], '01')
                                return f"{year}-{month_num}-{day.zfill(2)}"
                    elif len(match.groups()) == 1:
                        return f"{match.group(1)}-01-01"
                except (ValueError, IndexError):
                    continue
        
        return None
    
    def generate_deterministic_hash(self, text: str) -> str:
        """Generate a deterministic hash from text."""
        if not text:
            return None
        return hashlib.sha1(text.encode('utf-8')).hexdigest()[:16]
        
    def process_authors(self, authors_data: List[str]) -> List[Dict[str, str]]:
        """Process and clean author names, returning a list of author dicts with names and IDs."""
        if not authors_data:
            return []

        processed_authors = []
        for author_name in authors_data:
            if isinstance(author_name, str) and author_name.strip():
                clean_name = self.clean_text(author_name)
                if clean_name and len(clean_name) > 1:
                    author_id = f"Author_{self.generate_deterministic_hash(clean_name)}"
                    processed_authors.append({
                        'id': author_id,
                        'name': clean_name
                    })

        return processed_authors
    
    def process_mesh_terms(self, mesh_data: List[str]) -> List[Dict[str, str]]:
        """Process MeSH terms and generate IDs if needed."""
        if not mesh_data:
            return []
        
        processed_mesh = []
        for term in mesh_data:
            if isinstance(term, str) and term.strip():
                clean_term = self.clean_text(term)
                if clean_term:
                    # Split the term if it has the format "CODE:TERM"
                    if ':' in clean_term:
                        code, term_value = clean_term.split(':', 1)
                        mesh_id = self.generate_mesh_id(clean_term)
                        processed_mesh.append({
                            'id': mesh_id,
                            'mesh_id': mesh_id,
                            'term': term_value.strip(),
                            'code': code.strip()
                        })
                    else:
                        # Handle the case where there's no code
                        mesh_id = self.generate_mesh_id(clean_term)
                        processed_mesh.append({
                            'id': mesh_id,
                            'mesh_id': mesh_id,
                            'term': clean_term,
                            'code': ''
                        })
        
        return processed_mesh
    
    def process_chemicals(self, chemical_data: List[str]) -> List[Dict[str, str]]:
        """Process chemical names and generate IDs if needed."""
        if not chemical_data:
            return []
        
        processed_chemicals = []
        for chemical in chemical_data:
            if isinstance(chemical, str) and chemical.strip():
                clean_chemical = self.clean_text(chemical)
                if clean_chemical:
                    # Split the chemical if it has the format "CODE:NAME"
                    if ':' in clean_chemical:
                        code, name_value = clean_chemical.split(':', 1)
                        chemical_id = self.generate_chemical_id(clean_chemical)
                        processed_chemicals.append({
                            'id': chemical_id,
                            'chemical_id': chemical_id,
                            'name': name_value.strip(),
                            'code': code.strip()
                        })
                    else:
                        # Handle the case where there's no code
                        chemical_id = self.generate_chemical_id(clean_chemical)
                        processed_chemicals.append({
                            'id': chemical_id,
                            'chemical_id': chemical_id,
                            'name': clean_chemical,
                            'code': ''
                        })
        
        return processed_chemicals
    
    def process_publication_types(self, pub_type_data: List[str]) -> List[Dict[str, str]]:
        """Process publication types and generate IDs if needed."""
        if not pub_type_data:
            return []
        
        processed_types = []
        for pub_type in pub_type_data:
            if isinstance(pub_type, str) and pub_type.strip():
                clean_type = self.clean_text(pub_type)
                if clean_type:
                    # Split the publication type if it has the format "CODE:TYPE"
                    if ':' in clean_type:
                        code, type_value = clean_type.split(':', 1)
                        type_id = self.generate_publication_type_id(clean_type)
                        processed_types.append({
                            'id': type_id,
                            'type_id': code.strip(),
                            'type': type_value.strip()
                        })
                    else:
                        # Handle the case where there's no code
                        type_id = self.generate_publication_type_id(clean_type)
                        processed_types.append({
                            'id': type_id,
                            'type_id': type_id,
                            'type': clean_type
                        })
        
        return processed_types
    
    def process_keywords(self, keyword_data: List[str]) -> List[str]:
        """Process and clean keywords, returning a list of strings."""
        if not keyword_data:
            return []
        
        processed_keywords = []
        for keyword in keyword_data:
            if isinstance(keyword, str) and keyword.strip():
                clean_keyword = self.clean_text(keyword)
                if clean_keyword and len(clean_keyword) > 1:
                    processed_keywords.append(clean_keyword)
        
        return processed_keywords
    
    def process_grants(self, grant_data: List[Dict[str, str]]) -> List[Dict[str, str]]:
        """
        Process grant information according to schema.
        """
        if not grant_data:
            return []
        
        processed_grants = []
        for grant in grant_data:
            if isinstance(grant, dict):
                grant_id = grant.get('grant_id', '').strip()
                if grant_id:
                    clean_grant_id = self.clean_text(grant_id).replace(" ", "_")
                    processed_grants.append({
                        'id': f"Grant_{clean_grant_id}",
                        'grant_id': clean_grant_id,
                        'grant_acronym': self.clean_text(grant.get('grant_acronym', '')),
                        'agency': self.clean_text(grant.get('agency', ''))
                    })
                else:
                    clean_acronym = self.clean_text(grant.get('grant_acronym', ''))
                    clean_agency = self.clean_text(grant.get('agency', ''))
                    combined = (clean_acronym + clean_agency).strip().replace(" ", "_")
                    if combined:
                        hash_id = self.generate_deterministic_hash(combined)
                        processed_grants.append({
                            'id': f"Grant_{hash_id}",
                            'grant_id': hash_id,
                            'grant_acronym': clean_acronym,
                            'agency': clean_agency
                        })
        
        return processed_grants
    
    def process_journal_info(self, journal_data: Dict[str, str]) -> Dict[str, str]:
        """
        Process journal information according to schema.
        """
        if not journal_data or not isinstance(journal_data, dict):
            self.logger.debug(f"No journal data provided or invalid format: {journal_data}")
            return {}
        
        # Check both potential keys for journal name to handle different formats
        journal_name = self.clean_text(journal_data.get('journal', journal_data.get('name', '')))
        if not journal_name:
            self.logger.debug(f"Missing journal name in data: {journal_data}")
            
            # Use journal_title or medline_ta as fallbacks if name is missing
            journal_name = self.clean_text(journal_data.get('journal_title', journal_data.get('medline_ta', '')))
            if not journal_name:
                self.logger.warning(f"Could not determine journal name from data: {journal_data}")
                return {}
            
        # Get nlm_unique_id or generate a deterministic one based on journal name
        nlm_id = self.clean_text(journal_data.get('nlm_unique_id', ''))
        if not nlm_id:
            nlm_id = f"J_{self.generate_deterministic_hash(journal_name)}"
        
        # Create a unique journal ID with format Journal_{nlm_unique_id}
        journal_id = f"Journal_{nlm_id}"
        
        processed_journal = {
            'id': journal_id,  # Primary identifier for Neo4j
            'name': journal_name,
            'nlm_unique_id': nlm_id,
            'issn_linking': self.clean_text(journal_data.get('issn_linking', '')),
            'medline_ta': self.clean_text(journal_data.get('medline_ta', ''))
        }
        
        self.logger.debug(f"Processed journal: {processed_journal['name']} (ID: {processed_journal['id']})")
        return processed_journal
    
    def process_citations(self, reference_data: List[Dict[str, str]], pmid: str) -> List[Dict[str, str]]:
        """Process citation references and prepare them for the CITES relationship."""
        if not reference_data:
            return []
        
        processed_citations = []
        for ref in reference_data:
            if isinstance(ref, dict) and ref.get('pmid'):
                processed_citations.append({
                    'cited_pmid': ref.get('pmid'),
                    'citation_text': self.clean_text(ref.get('citation', '') or ref.get('text', ''))
                })
        
        return processed_citations
        
    def process_paper_data(self, article_data: Dict[str, Any], embedding: Optional[List[float]] = None) -> Tuple[Dict[str, Any], Dict[str, Any]]:
        """
        Process complete article data for database insertion.
        """
        pmid = str(article_data.get('pmid', '')).strip()
        if not pmid:
            raise ValueError("PMID is required for processing")
        
        title = self.clean_text(article_data.get('title', ''))
        abstract = self.clean_text(article_data.get('abstract', ''))
        pubdate = self.parse_date(article_data.get('pubdate', ''))
        doi = self.clean_text(article_data.get('doi', ''))
        pages = self.clean_text(article_data.get('pages', ''))
        issue = self.clean_text(article_data.get('issue', ''))
        languages = self.clean_text(article_data.get('languages', ''))
        country = self.clean_text(article_data.get('country', ''))

        authors = self.process_authors(article_data.get('authors', []))
        mesh_terms = self.process_mesh_terms(article_data.get('mesh_terms', []))
        chemicals = self.process_chemicals(article_data.get('chemical_list', []))
        publication_types = self.process_publication_types(article_data.get('publication_types', []))
        keywords = self.process_keywords(article_data.get('keywords', []))
        grants = self.process_grants(article_data.get('grant_ids', []))
        journal_info = self.process_journal_info(article_data.get('journal_info', {}))
        citations = self.process_citations(article_data.get('references', []), pmid)

        paper_node = {
            'id': f"Paper_{pmid}",
            'pmid': pmid,
            'title': title,
            'abstract': abstract,
            # Only include abstract_embeddings if we have an actual embedding vector
            'abstract_embeddings': {"vector": embedding} if embedding is not None else {},
            'pubdate': pubdate,
            'doi': doi,
            'pages': pages,
            'issue': issue,
            'languages': languages,
        }

        relations = {
            'authors': authors,
            'mesh_terms': mesh_terms,
            'chemicals': chemicals,
            'publication_types': publication_types,
            'keywords': keywords,
            'grants': grants,
            'journal_info': journal_info,
            'citations': citations,
            'country': country,
        }

        neo4j_data = {**paper_node, **relations}
        
        return {}, neo4j_data
    
    def validate_processed_data(self, dummy_data: Dict[str, Any], neo4j_data: Dict[str, Any]) -> bool:
        """Validate processed data before database insertion according to schema."""
        if not neo4j_data.get('pmid'):
            self.logger.error("PMID is missing from processed data")
            return False
        
        if not neo4j_data.get('title') and not neo4j_data.get('abstract'):
            self.logger.warning(f"Paper {neo4j_data['pmid']} has no title or abstract")
            
        # Validate required relationships data exists
        if neo4j_data.get('authors') and not all('name' in author for author in neo4j_data['authors']):
            self.logger.warning(f"Paper {neo4j_data['pmid']} has authors with missing name property")
            
        if neo4j_data.get('mesh_terms') and not all('mesh_id' in term and 'term' in term for term in neo4j_data['mesh_terms']):
            self.logger.warning(f"Paper {neo4j_data['pmid']} has mesh terms with missing required properties")
            
        if neo4j_data.get('journal_info') and not neo4j_data['journal_info'].get('id'):
            self.logger.warning(f"Paper {neo4j_data['pmid']} has journal info with missing id")
        
        return True
