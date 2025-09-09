import logging
import sys
from typing import Optional
from dataclasses import dataclass, field


@dataclass
class ProcessingStats:
    """Statistics for tracking PubMed processing progress."""
    files_processed: int = 0
    papers_processed: int = 0
    papers_failed: int = 0
    neo4j_inserts: int = 0
    neo4j_failures: int = 0
    embeddings_generated: int = 0
    embeddings_failed: int = 0
    current_file: str = ""
    
    def reset_file_stats(self):
        """Reset statistics for a new file."""
        self.current_file = ""
    
    def add_batch_results(self, papers: int, neo4j_success: int, neo4j_failed: int):
        """Add results from a batch processing."""
        self.papers_processed += papers
        self.neo4j_inserts += neo4j_success
        self.neo4j_failures += neo4j_failed
    
    def add_embedding_results(self, success: int, failed: int):
        """Add embedding generation results."""
        self.embeddings_generated += success
        self.embeddings_failed += failed
    
    def increment_neo4j_inserts(self):
        """Increment successful Neo4j inserts counter."""
        self.neo4j_inserts += 1
    
    def increment_neo4j_failures(self):
        """Increment failed Neo4j inserts counter."""
        self.neo4j_failures += 1

    def increment_papers_processed(self):
        """Increment papers processed counter."""
        self.papers_processed += 1

    def increment_papers_failed(self):
        """Increment papers failed counter."""
        self.papers_failed += 1

    def increment_files_processed(self):
        """Increment files processed counter."""
        self.files_processed += 1

    def log_summary(self, logger):
        """Log a summary of the processing statistics."""
        logger.info(f"Processing Summary:")
        logger.info(f"Files processed: {self.files_processed}")
        logger.info(f"Papers processed: {self.papers_processed}")
        logger.info(f"Papers failed: {self.papers_failed}")
        logger.info(f"Neo4j inserts: {self.neo4j_inserts}")
        logger.info(f"Neo4j failures: {self.neo4j_failures}")
        logger.info(f"Embeddings generated: {self.embeddings_generated}")
        logger.info(f"Embeddings failed: {self.embeddings_failed}")


class PubMedLogger:
    """Logger configuration for PubMed processing pipeline."""
    
    def __init__(self, log_level: str = "INFO", log_file: str = "logs/pubmed_processing.log", 
                 disable_progress_bars: bool = False):
        """Initialize the PubMed logger.
        
        Args:
            log_level: Logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL)
            log_file: Path to the log file
            disable_progress_bars: Whether to disable progress bars
        """
        self.log_level = getattr(logging, log_level.upper(), logging.INFO)
        self.log_file = log_file
        self.disable_progress_bars = disable_progress_bars
        
        # Create logs directory if it doesn't exist
        import os
        os.makedirs(os.path.dirname(self.log_file), exist_ok=True)
        
        # Configure the logger
        self._setup_logger()
    
    def _setup_logger(self):
        """Set up the logging configuration."""
        # Create logger
        self.logger = logging.getLogger('pubmed_pipeline')
        self.logger.setLevel(self.log_level)
        
        # Clear any existing handlers
        self.logger.handlers.clear()
        
        # Create formatters
        file_formatter = logging.Formatter(
            '%(asctime)s - %(name)s - %(levelname)s - %(funcName)s:%(lineno)d - %(message)s'
        )
        console_formatter = logging.Formatter('%(levelname)s:%(name)s:%(message)s')
        
        # Create file handler - receives all log messages at the configured level
        file_handler = logging.FileHandler(self.log_file)
        file_handler.setLevel(self.log_level)
        file_handler.setFormatter(file_formatter)
        
        # Create console handler - receives only WARNING and above
        console_handler = logging.StreamHandler(sys.stdout)
        console_handler.setLevel(logging.WARNING)  # Only WARNING and above go to console
        console_handler.setFormatter(console_formatter)
        
        # Add handlers to logger
        self.logger.addHandler(file_handler)
        self.logger.addHandler(console_handler)
        
        # Prevent propagation to root logger
        self.logger.propagate = False
    
    def get_logger(self):
        """Get the configured logger instance."""
        return self.logger
    
    def set_level(self, level: str):
        """Change the logging level."""
        new_level = getattr(logging, level.upper(), logging.INFO)
        self.logger.setLevel(new_level)
        for handler in self.logger.handlers:
            handler.setLevel(new_level)
