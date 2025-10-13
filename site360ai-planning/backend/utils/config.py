import os
from typing import Dict, Any
from dotenv import load_dotenv
from backend.site_optimisation.config import settings as api_settings

# Load environment variables
load_dotenv()

class Config:
    """
    Configuration class for accessing environment variables.
    """
    
    @staticmethod
    def get_db_config() -> Dict[str, Any]:
        """
        Get database configuration from environment variables.
        Uses the centralized APISettings from site_optimisation.config.
        """
        return {
            "dbname": api_settings.DB_NAME,
            "user": api_settings.DB_USER,
            "password": api_settings.DB_PASSWORD,
            "host": api_settings.DB_HOST,
            "port": str(api_settings.DB_PORT),
        }
    
    @staticmethod
    def get_optimization_config() -> Dict[str, Any]:
        """
        Get optimization algorithm configuration from environment variables.
        Uses the centralized APISettings from site_optimisation.config.
        """
        return api_settings.get_optimization_config()
    
    @staticmethod
    def get_server_config() -> Dict[str, Any]:
        """
        Get server configuration from environment variables.
        Uses the centralized APISettings from site_optimisation.config.
        """
        return {
            "host": api_settings.HOST,
            "port": api_settings.PORT,
            "debug": api_settings.DEBUG,
        }
