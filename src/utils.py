import re

from pyspark.sql import SparkSession, DataFrame

def read_source_file(
    spark: SparkSession,
    file_format:str,
    file_path: str,
    **options
    ) -> DataFrame:
    """Read a source file and return a DataFrame."""
    return spark.read.format(file_format).options(**options).load(file_path)

def standardize_column_names(df):
     """Standardize column names to snake_case."""
     columns =[
        col.strip().replace(" ","_").replace("-","_").lower()
        for col in df.columns
        ]
     
     if len(columns) != len(set(columns)):
        raise ValueError("Duplicate column names after standardization")

     return df.toDF(*columns)

def read_delta_table(
    spark: SparkSession,
    full_table_name: str
) -> DataFrame:
    """Read a registered Delta table into a DataFrame."""

    return spark.read.table(full_table_name)

def write_delta_table(
    df: DataFrame,
    full_table_name: str,
    mode: str = "overwrite",
    **options
) -> None:
    """Write a DataFrame to a Delta table."""

    (
        df.write
        .format("delta")
        .mode(mode)
        .options(**options)
        .saveAsTable(full_table_name)
    )

def validate_required_columns(
    df: DataFrame,
    required_columns: list[str]
) -> None:
    """Validate that all required columns exist in the DataFrame."""

    missing_columns = set(required_columns) - set(df.columns)

    if missing_columns:
        raise ValueError(
            f"Missing required columns: {sorted(missing_columns)}"
        )

    if df.isEmpty():
        raise ValueError("Source DataFrame is empty")