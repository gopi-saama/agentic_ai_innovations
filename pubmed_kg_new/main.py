import os
import sys

# Import our custom modules
from pubmedkg_processor import run_parsing_pipeline_single_file_mode
from pubmedkg_embedding_pipeline import run_embedding_pipeline
from logging_utils import PubMedLogger, ProcessingStats
from config import load_config

def main():
    # Use a fixed config file path or allow an optional override
    config_path = "config.json"
    
    # Allow override of config path via environment variable
    if os.environ.get("PUBMED_CONFIG_PATH"):
        config_path = os.environ.get("PUBMED_CONFIG_PATH")
    
    # Load configuration
    config = load_config(config_path)
    
    # Initialize logging
    disable_progress_bars = config.processing.disable_progress_bars if hasattr(config.processing, 'disable_progress_bars') else False
    pubmed_logger = PubMedLogger(
        log_level=config.processing.log_level, 
        log_file=config.processing.log_file,
        disable_progress_bars=disable_progress_bars
    )
    logger = pubmed_logger.get_logger()
    
    # Log configuration summary
    logger.info("Starting PubMed processing pipeline")
    logger.info(f"Configuration loaded from: {config_path}")
    logger.info(f"Operation mode: {config.processing.mode}")
    
    try:
        # STEP 1: Parse and store data
        if config.processing.mode in ["parse", "both"]:
            logger.info("Running parsing and graph loading pipeline")
            logger.info("Using single file processing mode")
            run_parsing_pipeline_single_file_mode(config_path)
        
        # STEP 2: Generate embeddings for papers with abstracts
        if config.processing.mode in ["embeddings", "both"]:
            logger.info("Running embedding generation pipeline")
            run_embedding_pipeline(config_path)
            
        logger.info("Complete pipeline execution finished")
            
    except KeyboardInterrupt:
        logger.info("Processing interrupted by user")
    except Exception as e:
        logger.critical(f"Critical error occurred: {e}")
        logger.exception("Exception details:")
        sys.exit(1)

if __name__ == "__main__":
    main()

# TODO: 
# 1. PubmedID
# 2. FileID
# 3. Abstract present or not
# 4. Interested fields present or not, have all nodes as columns

# Check abstract for this specific pubmed id - 39764644
