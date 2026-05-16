"""
Retry Handler utility.
Decorators for retrying transient failures in pipeline operations.
"""
import time
from functools import wraps
from typing import Callable, Any
from src.common.logger import get_logger

logger = get_logger(__name__)

def with_retry(max_retries: int = 3, backoff_sec: int = 5, exceptions: tuple = (Exception,)):
    """
    A decorator to retry a function upon failure.
    
    Args:
        max_retries (int): Maximum number of retries.
        backoff_sec (int): Seconds to wait before retrying.
        exceptions (tuple): Exceptions to catch and retry on.
    """
    def decorator(func: Callable) -> Callable:
        @wraps(func)
        def wrapper(*args, **kwargs) -> Any:
            retries = 0
            while retries < max_retries:
                try:
                    return func(*args, **kwargs)
                except exceptions as e:
                    retries += 1
                    logger.warning(f"Attempt {retries}/{max_retries} failed in {func.__name__}: {e}")
                    if retries >= max_retries:
                        logger.error(f"Max retries reached in {func.__name__}. Failing.")
                        raise
                    time.sleep(backoff_sec)
        return wrapper
    return decorator

# Example usage:
# @with_retry(max_retries=3)
# def fetch_api_data():
#     pass
