import os
import sys
import threading
import json
import time
from typing import Dict, Any, List, Set
from datetime import datetime
from tqdm import tqdm

# Import our custom modules
from sentence_embedder import SentenceEmbedder
from neo4j_manager import Neo4jManager
from logging_utils import PubMedLogger, ProcessingStats
from config import load_config

class EmbeddingTracker:
    """Tracks which papers have been processed for embeddings."""
    
    def __init__(self, tracker_file="embedding_tracker.json", logger=None):
        """Initialize the embedding tracker.
        
        Args:
            tracker_file (str): Path to the JSON file used to track progress
            logger: Logger instance for logging
        """
        self.tracker_file = tracker_file
        self.logger = logger
        self.processed_papers = self._load_tracker()
        
    def _load_tracker(self) -> Dict[str, Dict[str, bool]]:
        """Load the tracker file if it exists, or create a new tracking dict.
        
        Returns:
            Dict[str, Dict[str, bool]]: Dictionary mapping PMIDs to embedding status
        """
        if os.path.exists(self.tracker_file):
            try:
                with open(self.tracker_file, 'r') as f:
                    data = json.load(f)
                if self.logger:
                    self.logger.info(f"Loaded tracker file with {len(data)} papers")
                return data
            except Exception as e:
                if self.logger:
                    self.logger.error(f"Error loading tracker file: {e}. Creating new tracker.")
                return {}
        return {}
    
    def save_tracker(self):
        """Save the current tracking information to the tracker file."""
        try:
            with open(self.tracker_file, 'w') as f:
                json.dump(self.processed_papers, f, indent=2)
            if self.logger:
                self.logger.debug(f"Saved tracker file with {len(self.processed_papers)} papers")
        except Exception as e:
            if self.logger:
                self.logger.error(f"Error saving tracker file: {e}")
    
    def mark_processed(self, pmid: str, embedding_type: str):
        """Mark a paper as processed for a specific embedding type.
        
        Args:
            pmid (str): Paper PMID
            embedding_type (str): Type of embedding ('title' or 'abstract')
        """
        if pmid not in self.processed_papers:
            self.processed_papers[pmid] = {}
        
        self.processed_papers[pmid][embedding_type] = True
        
    def is_processed(self, pmid: str, embedding_type: str) -> bool:
        """Check if a paper has been processed for a specific embedding type.
        
        Args:
            pmid (str): Paper PMID
            embedding_type (str): Type of embedding ('title' or 'abstract')
            
        Returns:
            bool: True if the paper has been processed for the embedding type
        """
        if pmid in self.processed_papers and embedding_type in self.processed_papers[pmid]:
            return self.processed_papers[pmid][embedding_type]
        return False
    
    def get_processing_status(self) -> Dict[str, int]:
        """Get statistics about the processing status.
        
        Returns:
            Dict[str, int]: Dictionary with processing statistics
        """
        total_papers = len(self.processed_papers)
        title_processed = sum(1 for p in self.processed_papers.values() if p.get('title', False))
        abstract_processed = sum(1 for p in self.processed_papers.values() if p.get('abstract', False))
        fully_processed = sum(1 for p in self.processed_papers.values() 
                             if p.get('title', False) and p.get('abstract', False))
        
        return {
            "total_tracked": total_papers,
            "title_processed": title_processed,
            "abstract_processed": abstract_processed,
            "fully_processed": fully_processed
        }


def generate_embeddings_for_papers(neo4j_manager: Neo4jManager, embedder: SentenceEmbedder, 
                                 batch_size: int, stats: ProcessingStats, logger,
                                 tracker: EmbeddingTracker, show_progress: bool = True) -> bool:
    """Generate embeddings for all papers with title/abstract but no embeddings.
    
    This function will:
    1. Fetch papers with title/abstract but no embeddings from Neo4j
    2. Generate embeddings for each paper's title and abstract
    3. Update the papers with their embeddings in batches
    4. Track progress to enable resuming if interrupted
    """
    try:
        logger.info("Starting embedding generation for papers with titles and abstracts")
        
        # Get total papers to process for progress tracking
        total_papers_to_process = 0
        with neo4j_manager.driver.session(database=neo4j_manager.database) as count_session:
            result = count_session.run("""
            MATCH (p:Paper)
            WHERE (p.title IS NOT NULL AND p.title <> '' AND 
                  (p.title_embeddings IS NULL OR size(p.title_embeddings) = 0))
            OR (p.abstract IS NOT NULL AND p.abstract <> '' AND 
                (p.abstract_embeddings IS NULL OR size(p.abstract_embeddings) = 0))
            RETURN COUNT(p) as total
            """)
            total_papers_to_process = result.single()["total"]
        
        # Initialize progress bar
        pbar = None
        if show_progress:
            pbar = tqdm(total=total_papers_to_process, desc="Generating embeddings", unit="papers")
        
        # Query to fetch papers needing embeddings
        query = """
        MATCH (p:Paper)
        WHERE (p.title IS NOT NULL AND p.title <> '' AND 
              (p.title_embeddings IS NULL OR size(p.title_embeddings) = 0))
        OR (p.abstract IS NOT NULL AND p.abstract <> '' AND 
            (p.abstract_embeddings IS NULL OR size(p.abstract_embeddings) = 0))
        RETURN p.pmid as pmid, p.title as title, p.abstract as abstract
        LIMIT $batch_size
        """
        
        total_processed = 0
        total_title_embeddings_generated = 0
        total_abstract_embeddings_generated = 0
        total_failures = 0
        
        # Save tracker every N batches
        save_frequency = 5
        batch_counter = 0
        
        with neo4j_manager.driver.session(database=neo4j_manager.database) as session:
            while True:
                # Fetch a batch of papers
                result = session.run(query, {"batch_size": batch_size})
                papers = [record for record in result]
                
                if not papers:
                    logger.info("No more papers found needing embeddings")
                    break
                    
                logger.info(f"Processing batch of {len(papers)} papers for embedding generation")
                
                # Process embeddings for all papers in batch first
                embeddings_batch = []
                
                for paper in papers:
                    pmid = paper.get('pmid')
                    title = paper.get('title', '')
                    abstract = paper.get('abstract', '')
                    
                    # Dictionary to store embeddings for this paper
                    paper_embeddings = {"pmid": pmid}
                    
                    # Process title if needed
                    if title and not title.strip() == '' and not tracker.is_processed(pmid, 'title'):
                        title_embedding = embedder.encode(title)
                        if title_embedding:
                            paper_embeddings["title_embedding"] = title_embedding
                            total_title_embeddings_generated += 1
                            stats.add_embedding_results(1, 0)
                        else:
                            logger.warning(f"Failed to generate title embedding for PMID {pmid}")
                            total_failures += 1
                            stats.add_embedding_results(0, 1)
                    
                    # Process abstract if needed
                    if abstract and not abstract.strip() == '' and not tracker.is_processed(pmid, 'abstract'):
                        abstract_embedding = embedder.encode(abstract)
                        if abstract_embedding:
                            paper_embeddings["abstract_embedding"] = abstract_embedding
                            total_abstract_embeddings_generated += 1
                            stats.add_embedding_results(1, 0)
                        else:
                            logger.warning(f"Failed to generate abstract embedding for PMID {pmid}")
                            total_failures += 1
                            stats.add_embedding_results(0, 1)
                    
                    # Add to batch if any embeddings were generated
                    if "title_embedding" in paper_embeddings or "abstract_embedding" in paper_embeddings:
                        embeddings_batch.append(paper_embeddings)
                
                # Now update the database with the batch of embeddings
                if embeddings_batch:
                    try:
                        # Using a transaction for the batch update
                        with session.begin_transaction() as tx:
                            for item in embeddings_batch:
                                pmid = item["pmid"]
                                
                                # Update title embedding if available
                                if "title_embedding" in item:
                                    tx.run("""
                                    MATCH (p:Paper {pmid: $pmid})
                                    SET p.title_embeddings = $embeddings
                                    """, {"pmid": pmid, "embeddings": item["title_embedding"]})
                                    tracker.mark_processed(pmid, 'title')
                                
                                # Update abstract embedding if available
                                if "abstract_embedding" in item:
                                    tx.run("""
                                    MATCH (p:Paper {pmid: $pmid})
                                    SET p.abstract_embeddings = $embeddings
                                    """, {"pmid": pmid, "embeddings": item["abstract_embedding"]})
                                    tracker.mark_processed(pmid, 'abstract')
                        
                        logger.info(f"Successfully updated batch of {len(embeddings_batch)} papers")
                    except Exception as e:
                        logger.error(f"Failed to update batch: {e}")
                        total_failures += len(embeddings_batch)
                        stats.add_embedding_results(0, len(embeddings_batch))
                
                total_processed += len(papers)
                batch_counter += 1
                
                # Update progress bar
                if show_progress and pbar is not None:
                    pbar.update(len(papers))
                    pbar.set_postfix({
                        'title_emb': total_title_embeddings_generated,
                        'abstract_emb': total_abstract_embeddings_generated,
                        'failures': total_failures
                    })
                
                # Save tracker periodically
                if batch_counter % save_frequency == 0:
                    tracker.save_tracker()
                    status = tracker.get_processing_status()
                    logger.info(f"Tracker status: {status}")
                
                logger.info(f"Processed {total_processed} papers so far. "  
                          f"Generated {total_title_embeddings_generated} title embeddings, "
                          f"{total_abstract_embeddings_generated} abstract embeddings, {total_failures} failures.")
            
            # Close progress bar
            if show_progress and pbar is not None:
                pbar.close()
                
            # Final save of tracker
            tracker.save_tracker()
            
            logger.info(f"Embedding generation completed. Total processed: {total_processed}, " 
                      f"Total title embeddings: {total_title_embeddings_generated}, "
                      f"Total abstract embeddings: {total_abstract_embeddings_generated}, "
                      f"Total failures: {total_failures}")
            return True
            
    except Exception as e:
        logger.error(f"Error in embedding generation process: {e}")
        # Close progress bar on error
        if show_progress and 'pbar' in locals() and pbar is not None:
            pbar.close()
        # Save tracker on error too
        tracker.save_tracker()
        return False


def run_embedding_pipeline(config_path: str = "config.json", tracker_file: str = "embedding_tracker.json", show_progress: bool = True):
    """Run the embedding generation pipeline.
    
    Args:
        config_path (str): Path to the configuration file
        tracker_file (str): Path to the tracking file
    """
    # Load configuration
    config = load_config(config_path)

    # Initialize logging
    pubmed_logger = PubMedLogger(config.processing.log_level, config.processing.log_file)
    logger = pubmed_logger.get_logger()
    
    # Log configuration summary
    logger.info("Starting PubMed embedding generation pipeline")
    logger.info(f"Configuration loaded from: {config_path}")
    logger.info(f"Using tracker file: {tracker_file}")
    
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
        
        # Initialize the tracker
        tracker = EmbeddingTracker(tracker_file=tracker_file, logger=logger)
        status = tracker.get_processing_status()
        logger.info(f"Current tracker status: {status}")
                
        # Generate embeddings for papers with titles and abstracts
        generate_embeddings_for_papers(
            neo4j_manager, embedder, config.processing.batch_size, stats, logger, tracker, show_progress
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
    
    # Allow override of tracker file path via environment variable
    tracker_file = "embedding_tracker.json"
    if os.environ.get("PUBMED_TRACKER_PATH"):
        tracker_file = os.environ.get("PUBMED_TRACKER_PATH")
    
    # Get progress display preference from environment variable, defaults to True
    show_progress = True
    if os.environ.get("PUBMED_SHOW_PROGRESS") and os.environ.get("PUBMED_SHOW_PROGRESS").lower() == "false":
        show_progress = False
    
    run_embedding_pipeline(config_path, tracker_file, show_progress)
