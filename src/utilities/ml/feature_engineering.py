"""
Feature engineering utilities for ML workflows
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, when, expr, log, sqrt, abs as spark_abs
from pyspark.ml.feature import VectorAssembler, StandardScaler, StringIndexer
from pyspark.ml import Pipeline
from typing import List


def create_features_vector(df: DataFrame, feature_columns: List[str], 
                          output_col: str = "features") -> DataFrame:
    """
    Create a features vector from specified columns
    
    Args:
        df: Input DataFrame
        feature_columns: List of columns to include in features
        output_col: Name of output features column
        
    Returns:
        DataFrame with features vector
    """
    assembler = VectorAssembler(
        inputCols=feature_columns,
        outputCol=output_col
    )
    return assembler.transform(df)


def scale_features(df: DataFrame, input_col: str = "features", 
                  output_col: str = "scaled_features") -> DataFrame:
    """
    Scale features using StandardScaler
    
    Args:
        df: DataFrame with features vector
        input_col: Input features column
        output_col: Output scaled features column
        
    Returns:
        DataFrame with scaled features
    """
    scaler = StandardScaler(
        inputCol=input_col,
        outputCol=output_col,
        withStd=True,
        withMean=True
    )
    scaler_model = scaler.fit(df)
    return scaler_model.transform(df)


def encode_categorical_columns(df: DataFrame, categorical_columns: List[str]) -> DataFrame:
    """
    Encode categorical columns using StringIndexer
    
    Args:
        df: Input DataFrame
        categorical_columns: List of categorical columns to encode
        
    Returns:
        DataFrame with encoded categorical columns
    """
    indexers = []
    for col_name in categorical_columns:
        if col_name in df.columns:
            indexer = StringIndexer(
                inputCol=col_name,
                outputCol=f"{col_name}_indexed",
                handleInvalid="keep"
            )
            indexers.append(indexer)
    
    if indexers:
        pipeline = Pipeline(stages=indexers)
        pipeline_model = pipeline.fit(df)
        return pipeline_model.transform(df)
    
    return df


def create_polynomial_features(df: DataFrame, columns: List[str], degree: int = 2) -> DataFrame:
    """
    Create polynomial features for specified columns
    
    Args:
        df: Input DataFrame
        columns: Columns to create polynomial features for
        degree: Polynomial degree
        
    Returns:
        DataFrame with polynomial features
    """
    for col_name in columns:
        if col_name in df.columns:
            for d in range(2, degree + 1):
                new_col_name = f"{col_name}_poly_{d}"
                df = df.withColumn(new_col_name, col(col_name) ** d)
    
    return df


def create_log_features(df: DataFrame, columns: List[str]) -> DataFrame:
    """
    Create log-transformed features
    
    Args:
        df: Input DataFrame  
        columns: Columns to log-transform
        
    Returns:
        DataFrame with log features
    """
    for col_name in columns:
        if col_name in df.columns:
            log_col_name = f"{col_name}_log"
            df = df.withColumn(log_col_name, 
                when(col(col_name) > 0, log(col(col_name)))
                .otherwise(0))
    
    return df


def create_interaction_features(df: DataFrame, col1: str, col2: str) -> DataFrame:
    """
    Create interaction features between two columns
    
    Args:
        df: Input DataFrame
        col1: First column
        col2: Second column
        
    Returns:
        DataFrame with interaction features
    """
    interaction_col = f"{col1}_{col2}_interaction"
    return df.withColumn(interaction_col, col(col1) * col(col2))
