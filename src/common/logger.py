"""
Structured logging utility.
Ensures logs are formatted consistently (e.g., JSON) and pipeline-aware.
"""
import logging
import json
from datetime import datetime

class JSONFormatter(logging.Formatter):
    def format(self, record):
        log_record = {
            "timestamp": datetime.utcnow().isoformat() + "Z",
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "module": record.module,
            "funcName": record.funcName,
            "lineNo": record.lineno,
        }
        if record.exc_info:
            log_record["exception"] = self.formatException(record.exc_info)
        return json.dumps(log_record)

def get_logger(pipeline_name: str, level: int = logging.INFO) -> logging.Logger:
    """
    Creates and returns a structured logger for a specific pipeline.
    
    Args:
        pipeline_name (str): Name of the pipeline/module.
        level (int): Logging level.
        
    Returns:
        logging.Logger: Configured logger.
    """
    logger = logging.getLogger(pipeline_name)
    if not logger.handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(JSONFormatter())
        logger.addHandler(handler)
        logger.setLevel(level)
        logger.propagate = False
    return logger

# Example usage:
# logger = get_logger("bronze_ingestion")
# logger.info("Starting stream...")
