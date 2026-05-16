"""
Constants for the Real-Time Personalization Platform.
Defines standardized naming conventions, environment variables, and layer names.
"""

class MedallionLayer:
    BRONZE = "bronze"
    SILVER = "silver"
    GOLD = "gold"

class ConfigKeys:
    ENV = "APP_ENV"
    DEFAULT_ENV = "dev"
    SPARK_APP_NAME = "spark.app.name"

class StoragePaths:
    CHECKPOINT_BASE = "/mnt/checkpoints"
    DATA_BASE = "/mnt/data"
