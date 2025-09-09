import os
import json
import time
import logging
from typing import Dict, Any, List
from threading import Lock

class StatsTracker:
    """Track statistics for PubMed knowledge graph processing and update to file periodically."""
    
    def __init__(self, stats_file: str = "logs/pubmed_stats.json", issue_log_file: str = "logs/article_issues.log", save_interval: int = 10):
        """Initialize statistics tracker.
        
        Args:
            stats_file: Path to the statistics file
            issue_log_file: Path to log file for articles with issues
            save_interval: How often to save stats to file (in seconds)
        """
        self.stats_file = stats_file
        self.issue_log_file = issue_log_file
        self.save_interval = save_interval
        self.lock = Lock()
        self.last_save_time = 0
        
        # Configure logging for article issues
        self._setup_issue_logger()
        
        self.stats = {
            "start_time": time.time(),
            "last_updated": time.time(),
            "total": {
                "files_processed": 0,
                "articles_processed": 0,
                "neo4j_inserts_success": 0,
                "neo4j_inserts_failed": 0,
                "embeddings_success": 0,
                "embeddings_failed": 0,
                "articles_with_issues": 0,
            },
            "issue_counts": {
                "missing_title": 0,
                "missing_abstract": 0,
                "missing_pmid": 0,
                "missing_date": 0,
                "other_issues": 0
            },
            "current_file": {
                "name": "",
                "total_articles": 0,
                "articles_processed": 0,
                "neo4j_inserts_success": 0,
                "neo4j_inserts_failed": 0,
                "embeddings_success": 0,
                "embeddings_failed": 0,
                "articles_with_issues": 0,
                "batch_count": 0
            },
            "current_batch": {
                "number": 0,
                "articles": 0,
                "success": 0,
                "failure": 0
            },
            "single_file_stats": {
                "current_file": "",
                "batches_processed": 0,
                "total_batches": 0,
                "articles_processed": 0,
                "total_articles": 0,
                "completion_percentage": 0
            }
        }
        
        # Create directories for stats and log files if they don't exist
        os.makedirs(os.path.dirname(self.stats_file), exist_ok=True)
        os.makedirs(os.path.dirname(self.issue_log_file), exist_ok=True)
        
        # Save initial stats
        self._save_stats(force=True)
        
    def _setup_issue_logger(self):
        """Set up a logger for article issues."""
        self.issue_logger = logging.getLogger('article_issues')
        self.issue_logger.setLevel(logging.INFO)
        
        # Create file handler
        handler = logging.FileHandler(self.issue_log_file)
        handler.setLevel(logging.INFO)
        
        # Create formatter
        formatter = logging.Formatter('%(asctime)s - %(message)s')
        handler.setFormatter(formatter)
        
        # Add handler to logger
        self.issue_logger.addHandler(handler)
        
        # Prevent propagation to root logger
        self.issue_logger.propagate = False
    
    def update_file_stats(self, file_name: str, total_articles: int = None, total_batches: int = None):
        """Start tracking a new file."""
        with self.lock:
            if self.stats["current_file"]["name"] and self.stats["current_file"]["name"] != file_name:
                # A different file was being processed, increment counter
                self.stats["total"]["files_processed"] += 1
            
            # Reset current file stats
            self.stats["current_file"]["name"] = file_name
            if total_articles is not None:
                self.stats["current_file"]["total_articles"] = total_articles
            self.stats["current_file"]["articles_processed"] = 0
            self.stats["current_file"]["neo4j_inserts_success"] = 0
            self.stats["current_file"]["neo4j_inserts_failed"] = 0
            self.stats["current_file"]["embeddings_success"] = 0
            self.stats["current_file"]["embeddings_failed"] = 0
            self.stats["current_file"]["articles_with_issues"] = 0
            self.stats["current_file"]["batch_count"] = 0
            
            # Update single file stats
            self.stats["single_file_stats"]["current_file"] = file_name
            self.stats["single_file_stats"]["articles_processed"] = 0
            self.stats["single_file_stats"]["total_articles"] = total_articles if total_articles is not None else 0
            self.stats["single_file_stats"]["batches_processed"] = 0
            self.stats["single_file_stats"]["total_batches"] = total_batches if total_batches is not None else 0
            self.stats["single_file_stats"]["completion_percentage"] = 0
            
            # Save to file
            self._save_stats(force=True)
    
    def update_batch_stats(self, batch_number: int, articles: int, success: int, failure: int, total_batches: int = None):
        """Update statistics after a batch insertion."""
        with self.lock:
            # Update current batch
            self.stats["current_batch"]["number"] = batch_number
            self.stats["current_batch"]["articles"] = articles
            self.stats["current_batch"]["success"] = success
            self.stats["current_batch"]["failure"] = failure
            
            # Update current file stats
            self.stats["current_file"]["batch_count"] += 1
            self.stats["current_file"]["articles_processed"] += articles
            self.stats["current_file"]["neo4j_inserts_success"] += success
            self.stats["current_file"]["neo4j_inserts_failed"] += failure
            
            # Update total stats
            self.stats["total"]["articles_processed"] += articles
            self.stats["total"]["neo4j_inserts_success"] += success
            self.stats["total"]["neo4j_inserts_failed"] += failure
            
            # Update single file stats
            self.stats["single_file_stats"]["batches_processed"] += 1
            if total_batches is not None:
                self.stats["single_file_stats"]["total_batches"] = total_batches
            self.stats["single_file_stats"]["articles_processed"] += articles
            
            # Calculate completion percentage
            if self.stats["single_file_stats"]["total_articles"] > 0:
                percentage = (self.stats["single_file_stats"]["articles_processed"] / 
                             self.stats["single_file_stats"]["total_articles"]) * 100
                self.stats["single_file_stats"]["completion_percentage"] = round(percentage, 1)
            
            # Update timestamp
            self.stats["last_updated"] = time.time()
            
            # Save to file
            self._save_stats()
    
    def update_embedding_stats(self, success: int, failed: int):
        """Update embedding generation statistics."""
        with self.lock:
            self.stats["current_file"]["embeddings_success"] += success
            self.stats["current_file"]["embeddings_failed"] += failed
            self.stats["total"]["embeddings_success"] += success
            self.stats["total"]["embeddings_failed"] += failed
            
            # Save to file
            self._save_stats()
    
    def log_article_issue(self, pmid: str, issue_type: str, details: str = None):
        """Log an article with issues.
        
        Args:
            pmid: PubMed ID of the article (or other identifier)
            issue_type: Type of issue ('missing_title', 'missing_abstract', 'missing_pmid', 'missing_date', 'other')
            details: Additional details about the issue
        """
        with self.lock:
            # Update issue counts
            self.stats["total"]["articles_with_issues"] += 1
            self.stats["current_file"]["articles_with_issues"] += 1
            
            if issue_type in self.stats["issue_counts"]:
                self.stats["issue_counts"][issue_type] += 1
            else:
                self.stats["issue_counts"]["other_issues"] += 1
            
            # Log to file
            message = f"PMID: {pmid} - Issue: {issue_type}"
            if details:
                message += f" - Details: {details}"
                
            self.issue_logger.info(message)
            
            # Save stats periodically (not on every issue to reduce I/O)
            self._save_stats()
            
    def log_batch_issue(self, batch_number: int, issue_type: str, details: str = None):
        """Log issues with a batch.
        
        Args:
            batch_number: Batch number
            issue_type: Type of issue
            details: Additional details about the issue
        """
        message = f"Batch {batch_number} - Issue: {issue_type}"
        if details:
            message += f" - Details: {details}"
            
        self.issue_logger.warning(message)
    
    def get_current_stats(self) -> Dict[str, Any]:
        """Get current statistics."""
        with self.lock:
            return self.stats.copy()
    
    def get_summary(self) -> str:
        """Get a human-readable summary of current statistics."""
        with self.lock:
            duration = time.time() - self.stats["start_time"]
            hours = int(duration // 3600)
            minutes = int((duration % 3600) // 60)
            seconds = int(duration % 60)
            
            # Single file progress
            single_file = self.stats["single_file_stats"]
            if single_file["total_articles"] > 0:
                file_progress = f"{single_file['completion_percentage']}% complete - "
                file_progress += f"{single_file['articles_processed']}/{single_file['total_articles']} articles"
            else:
                file_progress = "No progress data available"
                
            # Issue summary
            issue_summary = ", ".join(
                f"{count} {issue.replace('_', ' ')}"
                for issue, count in self.stats["issue_counts"].items()
                if count > 0
            )
            
            if not issue_summary:
                issue_summary = "None"
            
            return (
                f"Processing Duration: {hours}h {minutes}m {seconds}s\n"
                f"Files Processed: {self.stats['total']['files_processed']}\n"
                f"Current File: {self.stats['current_file']['name']}\n"
                f"Current Progress: {file_progress}\n"
                f"Articles Processed: {self.stats['total']['articles_processed']}\n"
                f"Neo4j Inserts: {self.stats['total']['neo4j_inserts_success']} success, "
                f"{self.stats['total']['neo4j_inserts_failed']} failed\n"
                f"Embeddings: {self.stats['total']['embeddings_success']} success, "
                f"{self.stats['total']['embeddings_failed']} failed\n"
                f"Articles with Issues: {self.stats['total']['articles_with_issues']}\n"
                f"Issue Types: {issue_summary}\n"
            )
    
    def _save_stats(self, force: bool = False):
        """Save statistics to file.
        
        Args:
            force: If True, save regardless of time interval
        """
        current_time = time.time()
        
        # Only save if forced or if enough time has passed since last save
        if not force and (current_time - self.last_save_time) < self.save_interval:
            return
            
        try:
            with open(self.stats_file, 'w') as f:
                json.dump(self.stats, f, indent=2)
            self.last_save_time = current_time
        except Exception as e:
            # Use logging instead of print
            logging.error(f"Error saving stats to file: {e}")
            
    def update_stats(self, processing_stats):
        """Update internal statistics from a ProcessingStats object.
        
        Args:
            processing_stats: A ProcessingStats object containing current processing statistics
        """
        with self.lock:
            # Update total stats
            self.stats["total"]["files_processed"] = processing_stats.files_processed
            self.stats["total"]["articles_processed"] = processing_stats.papers_processed
            self.stats["total"]["neo4j_inserts_success"] = processing_stats.neo4j_inserts
            self.stats["total"]["neo4j_inserts_failed"] = processing_stats.neo4j_failures
            self.stats["total"]["embeddings_success"] = processing_stats.embeddings_generated
            self.stats["total"]["embeddings_failed"] = processing_stats.embeddings_failed
            
            # Update current file info
            self.stats["current_file"]["name"] = processing_stats.current_file
            
            # Save updated stats
            self._save_stats(force=True)
