import json
import os
import multiprocessing
from typing import Dict, Any, List, Optional

class Neo4jConfig:
    def __init__(self, config: Dict[str, Any]):
        self.uri: str = config.get("uri", "neo4j://127.0.0.1:7687")
        self.username: str = config.get("username", "neo4j")
        self.database: str = config.get("database", "neo4j")

        # Prioritize environment variable for password
        self.password: str = os.environ.get("NEO4J_PASSWORD", config.get("password"))
        self.password_source = "environment variable" if os.environ.get("NEO4J_PASSWORD") else "config file"

    def validate(self) -> List[str]:
        errors = []
        if not self.uri: errors.append("URI is required")
        if not self.username: errors.append("Username is required")
        if not self.password: errors.append("Password is required")
        if not self.database: errors.append("Database is required")
        return errors

class EmbeddingConfig:
    def __init__(self, config: Dict[str, Any]):
        self.model_name: str = config.get("model_name", "microsoft/BiomedNLP-PubMedBERT-base-uncased-abstract-fulltext")
        self.max_seq_length: int = config.get("max_seq_length", 512)
        self.vector_dimension: int = config.get("vector_dimension", 768)

    def validate(self) -> List[str]:
        errors = []
        if not self.model_name: errors.append("Model name is required")
        if not isinstance(self.max_seq_length, int) or self.max_seq_length <= 0: errors.append("Max sequence length must be a positive integer")
        if not isinstance(self.vector_dimension, int) or self.vector_dimension <= 0: errors.append("Vector dimension must be a positive integer")
        return errors

class PubMedConfig:
    def __init__(self, config: Dict[str, Any]):
        self.input_directory: str = config.get("input_directory", "data/pubmed")

    def validate(self) -> List[str]:
        errors = []
        if not self.input_directory: errors.append("Input directory is required")
        return errors

class ProcessingConfig:
    def __init__(self, config: Dict[str, Any]):
        self.progress_file: str = config.get("progress_file", "progress.mmap")
        self.log_file: str = config.get("log_file", "logs/pubmed_processing.log")
        self.log_level: str = config.get("log_level", "INFO").upper()
        self.create_schema: bool = config.get("create_schema", True)
        self.mode: str = config.get("mode", "both")
        # Get CPU count and multipliers
        self.cpu_count = multiprocessing.cpu_count()
        # Default thread multiplier is 2
        self.thread_times: int = config.get("thread_times", 2)
        # Default IO multiplier is 4 (higher for IO-bound tasks)
        self.io_multiplier: int = config.get("io_multiplier", 4)
        # Calculate thread count as CPU count * thread_times
        self.thread_count: int = self.cpu_count * self.thread_times
        # Batch size for embedding generation
        self.batch_size: int = config.get("batch_size", 1000)
        # Neo4j batch size for database operations (smaller than embedding batch size for better transaction management)
        self.neo4j_batch_size: int = config.get("neo4j_batch_size", 50)
        # Whether to process one file at a time with multiple processes (better memory efficiency)
        self.single_file_mode: bool = config.get("single_file_mode", False)
        # Whether to disable progress bars in logging
        self.disable_progress_bars: bool = config.get("disable_progress_bars", False)
        # Stats file for tracking processing statistics
        self.stats_file: str = config.get("stats_file", "logs/pubmed_stats.json")

    def validate(self) -> List[str]:
        errors = []
        if not self.progress_file: errors.append("Progress file path is required")
        if not self.log_file: errors.append("Log file path is required")
        if self.log_level not in ["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]: errors.append("Invalid log level")
        if self.mode not in ["parse", "embeddings", "both"]: errors.append("Invalid processing mode")
        if not isinstance(self.thread_times, int) or self.thread_times <= 0: errors.append("Thread times multiplier must be a positive integer")
        if not isinstance(self.io_multiplier, int) or self.io_multiplier <= 0: errors.append("IO multiplier must be a positive integer")
        if not isinstance(self.thread_count, int) or self.thread_count <= 0: errors.append("Calculated thread count must be a positive integer")
        if not isinstance(self.batch_size, int) or self.batch_size <= 0: errors.append("Batch size must be a positive integer")
        if not isinstance(self.neo4j_batch_size, int) or self.neo4j_batch_size <= 0: errors.append("Neo4j batch size must be a positive integer")
        if not self.stats_file: errors.append("Stats file path is required")
        return errors

class ConfigManager:
    def __init__(self, config_path: str):
        if not os.path.exists(config_path):
            raise FileNotFoundError(f"Configuration file not found: {config_path}")
        
        with open(config_path, 'r') as f:
            config = json.load(f)
            
        self.neo4j = Neo4jConfig(config.get("neo4j", {}))
        self.embedding = EmbeddingConfig(config.get("embedding", {}))
        self.pubmed = PubMedConfig(config.get("pubmed", {}))
        self.processing = ProcessingConfig(config.get("processing", {}))

    def validate_config(self) -> Dict[str, List[str]]:
        errors = {}
        if neo4j_errors := self.neo4j.validate(): errors["Neo4j"] = neo4j_errors
        if embedding_errors := self.embedding.validate(): errors["Embedding"] = embedding_errors
        if pubmed_errors := self.pubmed.validate(): errors["PubMed"] = pubmed_errors
        if processing_errors := self.processing.validate(): errors["Processing"] = processing_errors
        return errors

    def get_summary(self) -> Dict[str, Dict[str, Any]]:
        summary = {
            "Neo4j": {"URI": self.neo4j.uri, "Username": self.neo4j.username, "Database": self.neo4j.database, "Password Source": self.neo4j.password_source},
            "Embedding": {"Model": self.embedding.model_name, "Max Seq Length": self.embedding.max_seq_length},
            "PubMed": {"Input Directory": self.pubmed.input_directory},
            "Processing": {"Log Level": self.processing.log_level, "Create Schema": self.processing.create_schema, "Mode": self.processing.mode, "Thread Times": self.processing.thread_times, "Thread Count": self.processing.thread_count, "Single File Mode": self.processing.single_file_mode, "Stats File": self.processing.stats_file}
        }
        return summary

def load_config(config_path: str) -> ConfigManager:
    return ConfigManager(config_path)
