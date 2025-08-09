"""
Unit tests for Spark utilities
"""

import pytest
from src.utilities.spark_utils.session import create_spark_session, get_spark_ui_url


def test_create_spark_session():
    """Test Spark session creation"""
    spark = create_spark_session(app_name="test-app")
    
    assert spark is not None
    assert spark.sparkContext.appName == "test-app"
    assert spark.sparkContext.master == "local[*]"
    
    # Clean up
    spark.stop()


def test_create_spark_session_with_config():
    """Test Spark session creation with custom config"""
    custom_config = {
        "spark.sql.adaptive.enabled": "false"
    }
    
    spark = create_spark_session(
        app_name="test-config",
        config_dict=custom_config
    )
    
    assert spark is not None
    config_value = spark.conf.get("spark.sql.adaptive.enabled")
    assert config_value == "false"
    
    # Clean up
    spark.stop()


def test_get_spark_ui_url(spark):
    """Test getting Spark UI URL"""
    ui_url = get_spark_ui_url(spark)
    assert ui_url is not None
    assert "http" in ui_url
