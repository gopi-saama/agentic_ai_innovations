import os
import sys
import threading
from typing import Dict, Any

# Import our custom modules
from sentence_embedder import SentenceEmbedder
from neo4j_manager import Neo4jManager
from logging_utils import PubMedLogger, ProcessingStats
from config import load_config

def generate_embeddings_for_papers(neo4j_manager: Neo4jManager, embedder: SentenceEmbedder, 
                                 batch_size: int, stats: ProcessingStats, logger) -> bool:
    """Generate embeddings for all papers with abstract_text but no embeddings.
    
    This function will:
    1. Fetch papers with abstracts but no embeddings from Neo4j
    2. Generate embeddings for each paper's abstract
    3. Update the papers with their embeddings
    """
    try:
        logger.info("Starting embedding generation for papers with abstracts")
        
        # Create a query to fetch papers with abstracts but no embeddings
        query = """
        MATCH (p:Paper)
        WHERE p.abstract IS NOT NULL AND p.abstract <> ''
        AND (p.abstract_embeddings IS NULL OR size(p.abstract_embeddings) = 0)
        RETURN p.pmid as pmid, p.abstract as abstract
        LIMIT $batch_size
        """
        
        total_processed = 0
        total_embeddings_generated = 0
        total_failures = 0
        
        with neo4j_manager.driver.session(database=neo4j_manager.database) as session:
            while True:
                # Fetch a batch of papers
                result = session.run(query, {"batch_size": batch_size})
                papers = [record for record in result]
                
                if not papers:
                    logger.info("No more papers with abstracts found for embedding generation")
                    break
                    
                logger.info(f"Processing batch of {len(papers)} papers for embedding generation")
                
                # Process each paper in the batch
                for paper in papers:
                    pmid = paper.get('pmid')
                    abstract = paper.get('abstract')
                    
                    if not abstract or not abstract.strip():
                        logger.warning(f"Paper {pmid} has empty abstract, skipping")
                        total_failures += 1
                        continue
                    
                    # Generate embedding
                    embedding = embedder.encode(abstract)
                    if not embedding:
                        logger.warning(f"Failed to generate embedding for PMID {pmid}")
                        total_failures += 1
                        stats.increment_embeddings_failed()
                        continue
                        
                    # Update the paper with its embedding
                    update_query = """
                    MATCH (p:Paper {pmid: $pmid})
                    SET p.abstract_embeddings = $embeddings
                    RETURN p.pmid
                    """
                    
                    try:
                        session.run(update_query, {"pmid": pmid, "embeddings": embedding})
                        total_embeddings_generated += 1
                        stats.increment_embeddings_generated()
                        logger.debug(f"Updated embedding for PMID {pmid}")
                    except Exception as e:
                        logger.error(f"Failed to update embedding for PMID {pmid}: {e}")
                        total_failures += 1
                        stats.increment_embeddings_failed()
                
                total_processed += len(papers)
                logger.info(f"Processed {total_processed} papers so far. "  
                          f"Generated {total_embeddings_generated} embeddings, {total_failures} failures.")
            
            logger.info(f"Embedding generation completed. Total processed: {total_processed}, " 
                      f"Total embeddings generated: {total_embeddings_generated}, " 
                      f"Total failures: {total_failures}")
            return True
            
    except Exception as e:
        logger.error(f"Error in embedding generation process: {e}")
        return False


def run_embedding_pipeline(config_path: str = "config.json"):
    """Run the embedding generation pipeline."""
    # Load configuration
    config = load_config(config_path)

    # Initialize logging
    pubmed_logger = PubMedLogger(config.processing.log_level, config.processing.log_file)
    logger = pubmed_logger.get_logger()
    
    # Log configuration summary
    logger.info("Starting PubMed embedding generation pipeline")
    logger.info(f"Configuration loaded from: {config_path}")
    
    # Initialize statistics and components
    stats = ProcessingStats()
    neo4j_manager = None
    
    try:
        # Initialize Neo4j manager
        neo4j_manager = Neo4jManager(config.neo4j.uri, config.neo4j.username, config.neo4j.password, config.neo4j.database)
        
        logger.info("Starting embedding generation phase")
        
        # Initialize embedding model
        embedder = SentenceEmbedder(
            model_name=config.embedding.model_name,
            max_seq_length=config.embedding.max_seq_length
        )
                
        # Generate embeddings for papers with abstracts
        generate_embeddings_for_papers(
            neo4j_manager, embedder, config.processing.batch_size, stats, logger
        )
        
        logger.info("Embedding generation phase completed")
        stats.log_summary(logger)
        
    except KeyboardInterrupt:
        logger.info("Processing interrupted by user")
        stats.log_summary(logger)
    except Exception as e:
        logger.critical(f"Critical error occurred: {e}")
        logger.exception("Exception details:")
        stats.log_summary(logger)
        sys.exit(1)
    finally:
        # Cleanup
        if neo4j_manager:
            neo4j_manager.close()
        logger.info("Pipeline finished")

if __name__ == "__main__":
    # Allow override of config path via environment variable
    config_path = "config.json"
    if os.environ.get("PUBMED_CONFIG_PATH"):
        config_path = os.environ.get("PUBMED_CONFIG_PATH")
    
    run_embedding_pipeline(config_path)
