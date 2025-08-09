"""
Spark Session utilities for creating and configuring Spark sessions
"""

from pyspark.sql import SparkSession
from pyspark.conf import SparkConf
import os


def create_spark_session(app_name: str = "PySpark App", 
                        master: str = "local[*]",
                        config_dict: dict = None) -> SparkSession:
    """
    Create a Spark session with common configurations
    
    Args:
        app_name: Name of the Spark application
        master: Spark master URL
        config_dict: Additional Spark configurations
    
    Returns:
        SparkSession: Configured Spark session
    """
    builder = SparkSession.builder.appName(app_name).master(master)
    
    # Default configurations
    default_config = {
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.adaptive.coalescePartitions.enabled": "true",
        "spark.serializer": "org.apache.spark.serializer.KryoSerializer",
        "spark.sql.execution.arrow.pyspark.enabled": "true"
    }
    
    # Merge with user provided config
    if config_dict:
        default_config.update(config_dict)
    
    # Apply configurations
    for key, value in default_config.items():
        builder = builder.config(key, value)
    
    return builder.getOrCreate()


def stop_spark_session(spark: SparkSession) -> None:
    """
    Safely stop a Spark session
    
    Args:
        spark: SparkSession to stop
    """
    if spark:
        spark.stop()


def get_spark_ui_url(spark: SparkSession) -> str:
    """
    Get Spark UI URL
    
    Args:
        spark: Active SparkSession
    
    Returns:
        str: Spark UI URL
    """
    return spark.sparkContext.uiWebUrl
