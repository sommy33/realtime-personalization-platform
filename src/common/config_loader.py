"""
Configuration loading utility.
Loads environment-specific YAML configuration files.
"""
import os
import yaml
from typing import Dict, Any
from src.common.constants import ConfigKeys
from src.common.logger import get_logger

logger = get_logger(__name__)

class ConfigLoader:
    def __init__(self, config_dir: str = "configs"):
        self.config_dir = config_dir
        self.env = os.getenv(ConfigKeys.ENV, ConfigKeys.DEFAULT_ENV)
        logger.info(f"Initialized ConfigLoader for environment: {self.env}")

    def load_yaml(self, config_name: str) -> Dict[str, Any]:
        """
        Loads a specific YAML config file for the current environment.
        
        Args:
            config_name (str): The name of the config file (e.g., "spark_config.yaml").
            
        Returns:
            dict: Parsed configuration dictionary.
        """
        file_path = os.path.join(self.config_dir, self.env, config_name)
        if not os.path.exists(file_path):
            raise FileNotFoundError(f"Configuration file not found: {file_path}")
            
        with open(file_path, "r") as f:
            config = yaml.safe_load(f)
            
        logger.info(f"Loaded configuration from {file_path}")
        return config or {}

# Example usage:
# loader = ConfigLoader()
# spark_cfg = loader.load_yaml("spark_config.yaml")
