# KOL Detection System - Detailed Method Analysis

## System Overview
This system analyzes biomedical research authors using a Neo4j graph database containing PubMed data to identify Key Opinion Leaders (KOLs) in specific therapeutic areas.

## Core Architecture

### Data Classes
- **AuthorMetrics**: Stores comprehensive author statistics including publications, citations, collaborations, and KOL scores

### Main Class: KOLDetector
The central class that manages database connections and provides analysis methods.

## Phase-by-Phase Method Analysis

### Phase 1: Author Identification

#### `find_author_exact(author_name)`
- **Purpose**: Find authors with exact name matches
- **Query**: Simple MATCH on Author nodes with exact name
- **Returns**: List of exact matches
- **Use Case**: When you have the precise author name

#### `find_author_fuzzy(author_name, limit=10)`
- **Purpose**: Find similar author names using partial matching
- **Logic**: 
  - Splits author name into parts (first/last name)
  - Uses CONTAINS, STARTS WITH patterns for matching
  - Ranks results by match quality (0=exact, 1=starts with, etc.)
- **Memory Optimization**: Limits results to prevent large result sets
- **Use Case**: When dealing with name variations or typos

### Phase 2: Publication Analysis

#### `get_author_publications(author_name)`
- **Purpose**: Count total publications for an author
- **Query**: MATCH Author -> AUTHORED -> Paper relationship
- **Returns**: Total publication count
- **Handles**: NULL cases with COALESCE

#### `get_publications_by_year(author_name)`
- **Purpose**: Analyze publication trends over time
- **Logic**: 
  - Extracts year from pubdate field (handles different date formats)
  - Counts publications per year
  - Orders chronologically
- **Data Cleaning**: Handles various date formats in PubMed data

#### `get_authorship_positions(author_name)`
- **Purpose**: Analyze author position in publications (first, senior, middle author)
- **Current Limitation**: Simplified implementation counting by total author count
- **Note**: Real implementation would need author order data from PubMed

### Phase 3: Citation Analysis

#### `get_citation_metrics(author_name)`
- **Purpose**: Calculate comprehensive citation statistics
- **Metrics Calculated**:
  - Total citations across all papers
  - Average citations per paper
  - Most cited paper citations
- **Query Pattern**: Author -> Paper -> CITES relationships

#### `calculate_h_index(author_name)`
- **Purpose**: Calculate H-index (measure of research impact)
- **Algorithm**:
  1. Get citation count for each paper
  2. Sort in descending order
  3. Find largest number h where author has h papers with ≥h citations each
- **Handles**: Authors with no publications (returns 0)

### Phase 4: Collaboration Analysis

#### `get_collaboration_metrics(author_name)`
- **Purpose**: Analyze research collaboration patterns
- **Metrics**:
  - Unique collaborators count
  - Total collaboration instances
  - Maximum collaborations with single author
  - Average collaborations per collaborator
- **Memory Optimization**: Uses UNION to handle edge cases efficiently

#### `get_top_collaborators(author_name, limit=10)`
- **Purpose**: Identify most frequent collaborators
- **Returns**: Ranked list of collaborators by publication count
- **Use Case**: Understanding research networks

#### `get_international_collaborations(author_name)`
- **Purpose**: Measure global research reach
- **Metrics**: Countries published from, country list
- **Query**: Uses PUBLISHED_FROM relationship to Country nodes

#### `get_collaboration_patterns(author_name)`
- **Purpose**: Analyze collaboration behavior patterns
- **Categories**:
  - One-time collaborations
  - Repeat collaborations
  - Long-term collaborations (placeholder)
- **Insights**: Helps understand networking vs. deep partnerships

### Phase 5: Therapeutic Area Analysis

#### `get_therapeutic_area_expertise(author_name, ta_keywords)`
- **Purpose**: Measure expertise in specific medical areas
- **Method**: 
  - Uses MeSH (Medical Subject Headings) terms
  - Searches for keywords in MeSH terms of authored papers
  - Calculates specialization percentage
- **Parameters**: Accepts custom therapeutic area keywords
- **Default**: Cancer/oncology related terms

#### `get_clinical_trial_experience(author_name)`
- **Purpose**: Assess clinical research experience
- **Method**: Searches publication types for clinical trial indicators
- **Keywords**: "clinical trial", "randomized controlled trial", etc.
- **Returns**: Count and types of clinical trial publications

### Phase 6: Similar Author Detection

#### `find_similar_authors_by_mesh(author_name, min_overlap=5, limit=20)`
- **Purpose**: Find authors with similar research interests
- **Algorithm**:
  1. Get target author's MeSH terms
  2. Find other authors sharing minimum number of MeSH terms
  3. Calculate similarity scores
- **Memory Optimization**: Processes one author at a time to prevent memory issues
- **Similarity Score**: Percentage of shared MeSH terms

#### `find_authors_same_country_ta(author_name, ta_keywords, limit=10)`
- **Purpose**: Find authors from same country in same therapeutic area
- **Use Cases**: Regional collaboration opportunities, competitive analysis
- **Filters**: 
  - Same country publication history
  - Matching therapeutic area expertise
- **Memory Optimization**: Limits countries processed and uses efficient patterns

### Phase 7: Comprehensive KOL Scoring

#### `calculate_kol_score(author_name, ta_keywords, weights)`
- **Purpose**: Generate overall KOL assessment score (0-100)
- **Weighted Components**:
  - Publications (15%): Research productivity
  - Citations (25%): Research impact
  - Collaborators (15%): Network strength
  - TA Expertise (25%): Domain specialization
  - Clinical Trials (20%): Practical experience

- **Normalization**: Each metric normalized to 0-100 scale
- **Configurable**: Weights can be adjusted based on study needs

## Utility Methods

#### `get_comprehensive_author_analysis(author_name, ta_keywords)`
- **Purpose**: One-stop method for complete author assessment
- **Returns**: AuthorMetrics object with all key statistics
- **Error Handling**: Uses safe_get functions to handle missing data

#### `generate_kol_report(author_name, ta_keywords)`
- **Purpose**: Create formatted assessment report
- **Competency Levels**:
  - Highly Qualified (≥80): Principal investigator level
  - Moderately Qualified (≥60): Co-investigator level
  - Emerging Expert (≥40): Junior investigator
  - Specialist (≥20): Focused expertise
  - Not Recommended (<20): Insufficient credentials

#### `validate_author_exists(author_name)`
- **Purpose**: Check if author exists in database
- **Use Case**: Input validation before running expensive queries

#### `test_all_queries(test_author)`
- **Purpose**: System validation and debugging
- **Tests**: All query methods with sample author
- **Returns**: Pass/fail status for each method

## Key Technical Features

### Memory Optimization Strategies
1. **Query Limits**: Prevents unbounded result sets
2. **Batch Processing**: Processes data in smaller chunks
3. **Efficient Patterns**: Uses optimized Cypher query patterns
4. **Union Queries**: Handles edge cases without collecting large datasets

### Error Handling
1. **Safe Extraction**: safe_get() functions handle missing data
2. **Null Handling**: COALESCE in queries prevents null errors
3. **Exception Logging**: Comprehensive error logging throughout
4. **Graceful Degradation**: System continues working with partial data

### Database Schema Assumptions
The system assumes a Neo4j graph with these node types:
- **Author**: Research authors
- **Paper**: Publications
- **MeshTerm**: Medical subject headings
- **Country**: Publication locations
- **Journal**: Publication venues
- **PublicationType**: Types of publications

And these relationship types:
- **AUTHORED**: Author -> Paper
- **CITES**: Paper -> Paper
- **HAS_MESH_TERM**: Paper -> MeshTerm
- **PUBLISHED_FROM**: Paper -> Country
- **HAS_PUBLICATION_TYPE**: Paper -> PublicationType

## Practical Applications
1. **Clinical Trial Site Selection**: Identify qualified investigators
2. **Advisory Board Selection**: Find domain experts
3. **Competitive Intelligence**: Analyze competitor research networks
4. **Academic Partnerships**: Discover collaboration opportunities
5. **Medical Affairs**: Identify key stakeholders in therapeutic areas