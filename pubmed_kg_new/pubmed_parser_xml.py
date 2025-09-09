import json
import re
import pubmed_parser as pp
import logging
import hashlib

def parse_and_process_pubmed_xml(file_path: str, remove_title_brackets: bool = True, logger=None) -> list[dict]:
    """
    Parses a MEDLINE XML file, then cleans and restructures the data for each article.

    This function combines parsing and processing:
    1. Parses the XML file to extract article data, including authors, grants, and references.
    2. For each article, it cleans and formats the data:
       - Combines author 'forename' and 'lastname' into a full name.
       - Splits semicolon-separated strings (mesh terms, keywords, etc.) into lists.
       - Optionally removes square brackets from the title.
       - Ensures the PMID is added to each grant record.
       - Explicitly handles abstract field, handling both string and list formats
       - Standardizes pubdate, doi, pages, issue fields
       - Processes languages field, supporting both string and list formats
       - Structures journal information for database consistency

    Args:
        file_path (str): The path to the MEDLINE XML file (can be gzipped).
        remove_title_brackets (bool): If True, removes square brackets from title text.
        logger: Optional logger instance for logging messages.

    Returns:
        list[dict]: A list of cleaned and restructured article dictionaries containing:
                    - pmid: Unique identifier (required)
                    - title: Article title (cleaned)
                    - abstract: Article abstract (cleaned and joined if in parts)
                    - pubdate: Publication date
                    - doi: Digital Object Identifier
                    - pages: Article page numbers
                    - issue: Journal issue number
                    - languages: Article language(s)
                    - authors, journal_info, etc.
    """
    try:
        raw_articles = list(pp.parse_medline_xml(
            file_path,
            year_info_only=False,
            nlm_category=True,
            author_list=True,
            reference_list=True
        ))
    except Exception as e:
        if logger:
            logger.error(f"Error parsing XML file {file_path}: {e}")
        else:
            logging.error(f"Error parsing XML file {file_path}: {e}")
        return []

    processed_articles = []
    for raw_data in raw_articles:
        if 'pmid' not in raw_data or not raw_data['pmid']:
            if logger:
                logger.warning(f"Skipping an article in {file_path} due to missing PMID.")
            else:
                logging.warning(f"Skipping an article in {file_path} due to missing PMID.")
            continue

        cleaned_data = {}
        for key, value in raw_data.items():
            if key == 'authors' and isinstance(value, list):
                authors_list = [
                    f"{author.get('forename', '')} {author.get('lastname', '')}".strip()
                    for author in value
                ]
                cleaned_data['authors'] = authors_list

            elif key == 'title':
                if isinstance(value, list):
                    flat_values = []
                    for item in value:
                        if isinstance(item, list):
                            flat_values.extend(map(str, item))
                        elif item is not None:
                            flat_values.append(str(item))
                    title_str = ' '.join(flat_values)
                else:
                    title_str = str(value or "")

                if remove_title_brackets:
                    title_str = re.sub(r'\[|\]', '', title_str)
                cleaned_data[key] = title_str

            elif key in ['mesh_terms', 'publication_types', 'chemical_list', 'keywords'] and isinstance(value, str):
                cleaned_data[key] = [item.strip() for item in value.split(';') if item.strip()]

            elif key == 'grant_ids' and isinstance(value, list):
                # Add PMID to each grant for easy reference
                pmid = raw_data.get('pmid', '')
                for grant in value:
                    grant['pmid'] = pmid
                cleaned_data[key] = value
                
            elif key == 'abstract':
                # Clean and process abstract text
                if isinstance(value, str):
                    abstract_text = value.strip()
                    cleaned_data[key] = abstract_text
                elif isinstance(value, list):
                    abstract_parts = []
                    for item in value:
                        if isinstance(item, str):
                            abstract_parts.append(item.strip())
                        elif isinstance(item, list):
                            abstract_parts.extend([str(part).strip() for part in item if part is not None])
                    abstract_text = ' '.join(abstract_parts)
                    cleaned_data[key] = abstract_text
                else:
                    cleaned_data[key] = str(value) if value is not None else ''
                    
            elif key == 'pubdate':
                # Ensure pubdate is properly formatted
                cleaned_data[key] = str(value).strip() if value else ''
                
            elif key == 'doi':
                # Clean DOI value
                cleaned_data[key] = str(value).strip() if value else ''
                
            elif key == 'pages':
                # Clean pages value
                cleaned_data[key] = str(value).strip() if value else ''
                
            elif key == 'issue':
                # Clean issue value
                cleaned_data[key] = str(value).strip() if value else ''
                
            elif key == 'languages':
                # Process languages
                if isinstance(value, str):
                    # Handle semicolon-separated languages
                    if ';' in value:
                        cleaned_data[key] = [lang.strip() for lang in value.split(';') if lang.strip()]
                    else:
                        cleaned_data[key] = value.strip()
                elif isinstance(value, list):
                    cleaned_data[key] = [str(lang).strip() for lang in value if lang]
                else:
                    cleaned_data[key] = str(value) if value else ''
                    
            else:
                cleaned_data[key] = value
        
        # Extract and process journal information
        journal_info = {}
        journal_name = raw_data.get('journal', '')
        journal_nlm = raw_data.get('journal_nlm_id', '')
        journal_issn = raw_data.get('journal_issn', '')
        journal_medline_ta = raw_data.get('medline_ta', '')
        
        if journal_name or journal_nlm or journal_issn or journal_medline_ta:
            # Generate a deterministic journal ID if nlm_id is not available
            if not journal_nlm:
                if journal_name:
                    journal_nlm = f"J_{hashlib.sha1(journal_name.encode('utf-8')).hexdigest()[:10]}"
                else:
                    # Use medline_ta as fallback
                    text_for_id = journal_medline_ta or journal_issn or 'unknown_journal'
                    journal_nlm = f"J_{hashlib.sha1(text_for_id.encode('utf-8')).hexdigest()[:10]}"
            
            journal_id = f"Journal_{journal_nlm}"
            
            journal_info = {
                'id': journal_id,
                'name': journal_name,
                'nlm_unique_id': journal_nlm,
                'issn_linking': journal_issn,
                'medline_ta': journal_medline_ta
            }
            
            if logger:
                logger.debug(f"Extracted journal info: {journal_info['name']} (ID: {journal_info['id']})")
            
            # Add journal_info to the cleaned_data
            cleaned_data['journal_info'] = journal_info

        processed_articles.append(cleaned_data)

    return processed_articles