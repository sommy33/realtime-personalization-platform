"""
Checkpoint Manager utility.
Ensures deterministic, replay-safe checkpoint path generation.
"""
import os
from src.common.constants import StoragePaths

class CheckpointManager:
    @staticmethod
    def get_checkpoint_path(pipeline_name: str, layer: str, table_name: str) -> str:
        """
        Generates a standardized checkpoint path for a streaming query.
        
        Args:
            pipeline_name (str): Name of the pipeline.
            layer (str): Medallion layer (bronze, silver, gold).
            table_name (str): Target table name.
            
        Returns:
            str: Full checkpoint path.
        """
        path = os.path.join(StoragePaths.CHECKPOINT_BASE, layer, pipeline_name, table_name)
        # In a real environment, this would be an S3/ADLS/GCS path.
        return path

# Example usage:
# chkpt = CheckpointManager.get_checkpoint_path("clickstream_ingest", "bronze", "raw_clicks")
