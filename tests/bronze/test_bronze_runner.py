import pytest
import yaml
from unittest.mock import patch
from src.bronze.bronze_pipeline_runner import BronzePipelineRunner

def test_runner_initialization(tmp_path):
    # Create a dummy config
    config_data = {
        "spark": {
            "spark.master": "local[2]"
        },
        "bronze": {
            "dlq": {"table_path": "/tmp/a", "checkpoint_path": "/tmp/b"},
            "cdc": {"enabled": False},
            "clickstream": {"enabled": False}
        }
    }
    
    config_file = tmp_path / "dummy_config.yaml"
    with open(config_file, "w") as f:
        yaml.dump(config_data, f)
        
    runner = BronzePipelineRunner(str(config_file))
    
    assert runner.config["bronze"]["cdc"]["enabled"] is False
    assert runner.spark is not None

@patch("src.bronze.ingest_mysql_cdc.MySQLCDCStreamIngester")
@patch("src.bronze.ingest_clickstream.ClickstreamIngester")
def test_runner_run(MockClickstream, MockCDC, tmp_path):
    config_data = {
        "spark": {
            "spark.master": "local[2]"
        },
        "bronze": {
            "dlq": {"table_path": "/tmp/a", "checkpoint_path": "/tmp/b"},
            "cdc": {"enabled": True, "kafka": {}, "table_path": "/t", "checkpoint_path": "/c"},
            "clickstream": {"enabled": True, "kafka": {}, "table_path": "/t2", "checkpoint_path": "/c2"}
        }
    }
    
    config_file = tmp_path / "dummy_config2.yaml"
    with open(config_file, "w") as f:
        yaml.dump(config_data, f)
        
    runner = BronzePipelineRunner(str(config_file))
    
    runner.run()
    
    assert MockCDC.called
    assert MockClickstream.called
