import os
import logging
from typing import Dict, Any
from glob import glob
from tqdm import tqdm, tqdm_notebook

# Import our custom modules
from pubmed_parser_xml import parse_and_process_pubmed_xml
from sentence_embedder import SentenceEmbedder
from data_processor import PubMedDataProcessor
from neo4j_manager import Neo4jManager
from logging_utils import PubMedLogger, ProcessingStats
from config import load_config
from progress_tracker import MmapProgressTracker
from stats_tracker import StatsTracker

def run_parsing_pipeline_single_file_mode(config_path: str = "config.json"):
    """
    Run the parsing and loading pipeline in single file mode.
    This is a simplified version that processes files sequentially without concurrency.
    """
    # Load configuration
    config = load_config(config_path)

    # Initialize logging
    pubmed_logger = PubMedLogger(
        log_level=config.processing.log_level,
        log_file=config.processing.log_file,
        disable_progress_bars=getattr(config.processing, 'disable_progress_bars', False)
    )
    logger = pubmed_logger.get_logger()
    
    # Log configuration summary
    logger.info("Starting PubMed parsing and loading pipeline in single file mode")
    logger.info(f"Configuration loaded from: {config_path}")
    
    # Initialize statistics and components
    stats = ProcessingStats()
    stats_tracker = StatsTracker(config.processing.stats_file)
    neo4j_manager = None
    progress_tracker = None
    
    try:
        # Initialize Neo4j manager
        neo4j_manager = Neo4jManager(
            config.neo4j.uri, 
            config.neo4j.username, 
            config.neo4j.password, 
            config.neo4j.database
        )
        
        # Create schema if requested
        if config.processing.create_schema:
            logger.info("Creating Neo4j schema")
            neo4j_manager.create_constraints_and_indexes()
        
        logger.info("Starting data parsing and storage phase")
        
        # Initialize components needed for parsing
        data_processor = PubMedDataProcessor()
        progress_tracker = MmapProgressTracker(config.processing.progress_file)
        
        # For parse-only mode, we can skip loading the embedding model
        embedder = None
        skip_embeddings = config.processing.mode == "parse"
        
        if config.processing.mode == "both" or config.processing.mode == "embeddings":
            embedder = SentenceEmbedder(
                model_name=config.embedding.model_name,
                max_seq_length=config.embedding.max_seq_length
            )
        
        # Validate input directory
        if not config.pubmed.input_directory:
            logger.error("Input directory not specified in config")
            return
        
        if not os.path.exists(config.pubmed.input_directory):
            logger.error(f"Input directory does not exist: {config.pubmed.input_directory}")
            return
        
        # Get XML files from the input directory
        xml_files = sorted(glob(os.path.join(config.pubmed.input_directory, "*.xml.gz")))
        if not xml_files:
            logger.warning(f"No .xml.gz files found in {config.pubmed.input_directory}")
            return

        logger.info(f"Found {len(xml_files)} XML files to process")
        
        # Track files to process (respecting previous progress)
        start_processing = progress_tracker.current_file is None
        files_to_process = []
        
        for file_path in xml_files:
            file_name = os.path.basename(file_path)
            
            # Resume from last processed file if needed
            if not start_processing:
                if file_name == progress_tracker.current_file:
                    start_processing = True
                else:
                    logger.info(f"Skipping already processed file: {file_name}")
                    continue
            
            files_to_process.append(file_path)
        
        if not files_to_process:
            logger.info("No new files to process")
            return
        
        total_files = len(files_to_process)
        # Create a progress bar for files
        file_progress_bar = None
        if not getattr(config.processing, 'disable_progress_bars', False):
            file_progress_bar = tqdm(total=total_files, desc="Files", position=0, leave=True)
            
        for file_index, file_path in enumerate(files_to_process, 1):
            file_name = os.path.basename(file_path)
            logger.info(f"Processing file {file_index}/{total_files}: {file_name}")
            
            # Process the XML file
            success = process_single_xml_file(
                file_path, 
                neo4j_manager, 
                embedder, 
                data_processor, 
                progress_tracker, 
                stats, 
                logger,
                skip_embeddings,
                config.processing.neo4j_batch_size
            )
            
            if success:
                stats.increment_files_processed()
                logger.info(f"Successfully completed processing {file_name} [{file_index}/{total_files}]")
            else:
                logger.error(f"Failed to process {file_name}")
                
            # Update file progress bar
            if file_progress_bar is not None:
                file_progress_bar.update(1)
            
            # Update stats file periodically
            if file_index % 5 == 0 or file_index == total_files:
                stats.log_summary(logger)
                stats_tracker.update_stats(stats)
        
        # Close file progress bar if it exists
        if file_progress_bar is not None:
            file_progress_bar.close()
            
        logger.info("Data parsing and storage phase completed")
        stats.log_summary(logger)
        stats_tracker.update_stats(stats)
        
    except KeyboardInterrupt:
        logger.info("Processing interrupted by user")
        stats.log_summary(logger)
        if stats_tracker:
            stats_tracker.update_stats(stats)
        # Close file progress bar if it exists
        if 'file_progress_bar' in locals() and file_progress_bar is not None:
            file_progress_bar.close()
    except Exception as e:
        logger.critical(f"Critical error occurred: {e}")
        logger.exception("Exception details:")
        stats.log_summary(logger)
        if stats_tracker:
            stats_tracker.update_stats(stats)
        # Close file progress bar if it exists
        if 'file_progress_bar' in locals() and file_progress_bar is not None:
            file_progress_bar.close()
    finally:
        # Cleanup
        if neo4j_manager:
            neo4j_manager.close()
        logger.info("Pipeline finished")


def process_single_xml_file(file_path: str, neo4j_manager: Neo4jManager,
                           embedder: SentenceEmbedder, data_processor: PubMedDataProcessor,
                           progress_tracker, stats, logger, skip_embeddings: bool = False,
                           batch_size: int = 50) -> bool:
    """
    Process a single XML file, parsing articles and loading them into Neo4j database.
    Uses batch processing for Neo4j inserts for better performance.
    """
    file_name = os.path.basename(file_path)
    logger.info(f"Processing file {file_name}")
    
    # Get the last processed PMID if needed
    last_processed_pmid = progress_tracker.current_pmid if file_name == progress_tracker.current_file else None
    found_last_pmid = last_processed_pmid is None
    
    try:
        articles = parse_and_process_pubmed_xml(file_path, logger=logger)
        
        if not articles:
            logger.warning(f"No valid articles found in {file_name}")
            return True  # Count as successful even if no articles (file might be empty or corrupted)
        
        logger.info(f"Processing {len(articles)} articles from {file_name}")
        
        # Prepare for batch processing
        batch_data = []
        total_processed = 0
        total_success = 0
        total_failure = 0
        
        # Create batch progress bar
        batch_progress_bar = None
        if not logger.handlers[0].level > logging.INFO:  # Only create progress bar if logging level allows it
            batch_progress_bar = tqdm(total=len(articles), desc=f"Processing {file_name}", position=1, leave=False)
        
        # Process articles
        for article in articles:
            pmid = article.get('pmid')
            if not pmid:
                continue
                
            # Skip if we haven't reached the last processed PMID yet
            if not found_last_pmid:
                if pmid == last_processed_pmid:
                    found_last_pmid = True
                continue
                
            abstract = article.get('abstract', '')
            embedding = None
            
            # Generate embedding if we have abstract and embedding is not skipped
            if not skip_embeddings and abstract and abstract.strip() and embedder is not None:
                try:
                    embedding = embedder.encode(abstract)
                    if embedding is not None:
                        stats.increment_embeddings_generated()
                    else:
                        stats.increment_embeddings_failed()
                except Exception as e:
                    logger.warning(f"Error generating embedding: {e}")
                    stats.increment_embeddings_failed()
            
            # Process and validate the article data
            _, neo4j_data = data_processor.process_paper_data(article, embedding)
            
            # Add to batch
            batch_data.append(neo4j_data)
            total_processed += 1
            
            # Update progress after each article
            progress_tracker.update(file_name, pmid)
            
            # Update batch progress bar
            if batch_progress_bar is not None:
                batch_progress_bar.update(1)
            
            # Process batch if it reaches the threshold
            if len(batch_data) >= batch_size:
                batch_results = batch_insert_to_neo4j(batch_data, neo4j_manager, stats, logger)
                total_success += batch_results.get("success", 0)
                total_failure += batch_results.get("failure", 0)
                
                # Update paper stats
                for _ in range(batch_results.get("success", 0)):
                    stats.increment_papers_processed()
                for _ in range(batch_results.get("failure", 0)):
                    stats.increment_papers_failed()
                
                # Log batch progress (only to log file, not to console)
                # logger.info(f"Batch processed {len(batch_data)} articles from {file_name} with {batch_results.get('success', 0)} successes")
                
                # Clear batch
                batch_data = []
        
        # Process any remaining articles in the batch
        if batch_data:
            batch_results = batch_insert_to_neo4j(batch_data, neo4j_manager, stats, logger)
            total_success += batch_results.get("success", 0)
            total_failure += batch_results.get("failure", 0)
            
            # Update paper stats
            for _ in range(batch_results.get("success", 0)):
                stats.increment_papers_processed()
            for _ in range(batch_results.get("failure", 0)):
                stats.increment_papers_failed()
            
            logger.info(f"Final batch processed {len(batch_data)} articles from {file_name} with {batch_results.get('success', 0)} successes")
        
        # Close batch progress bar
        if batch_progress_bar is not None:
            batch_progress_bar.close()
            
        logger.info(f"Completed processing {file_name} - Total: {total_processed}, Success: {total_success}, Failed: {total_failure}")
        return True
        
    except Exception as e:
        logger.error(f"Error processing {file_name}: {e}")
        return False


def batch_insert_to_neo4j(batch_data, neo4j_manager, stats, logger):
    """Insert a batch of articles into Neo4j with a single transaction."""
    # logger.info(f"Batch inserting {len(batch_data)} articles")
    
    try:
        results = neo4j_manager.batch_upsert(batch_data)
        
        # Update statistics based on results
        success_count = results.get("success", 0)
        failure_count = results.get("failure", 0)
        
        for _ in range(success_count):
            stats.increment_neo4j_inserts()
        for _ in range(failure_count):
            stats.increment_neo4j_failures()
        
        # logger.info(f"Batch insert completed: {success_count} successful, {failure_count} failed")
        return results
            
    except Exception as e:
        logger.error(f"Failed to execute batch upsert transaction: {e}")
        for _ in range(len(batch_data)):
            stats.increment_neo4j_failures()
        return {"success": 0, "failure": len(batch_data)}
