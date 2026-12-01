import pytest
from pyspark.sql import SparkSession

from src.utils import (
    standardize_column_names,
    validate_required_columns
)

@pytest.fixture(scope="session")
def spark():
    session = SparkSession.getActiveSession()
    if session is None:
        raise RuntimeError("No active Spark session available")
    return session

def test_standardize_column_names(spark):
    df = spark.createDataFrame(
        [("C001", "Furniture", 100, "P001", "01/12/2026")],
        [
            "Customer ID",
            "Sub-Category",
            "PROFIT",
            "product_id",
            " Order Date "
        ]
    )

    result = standardize_column_names(df)
    expected_columns = [
        "customer_id",
        "sub_category",
        "profit",
        "product_id",
        "order_date"
    ]
    assert result.columns == expected_columns

def test_duplicate_column_names(spark):
    df = spark.createDataFrame(
        [("C001", "C002")],
        ["Customer ID", "Customer-ID"]
    )

    with pytest.raises(ValueError):
        standardize_column_names(df)

def test_required_columns_present(spark):
    df = spark.createDataFrame(
        [("P001", "Furniture", 100)],
        ["product_id", "category", "price"]
    )

    validate_required_columns(
        df,
        ["product_id", "category"]
    )

def test_missing_required_columns(spark):
    df = spark.createDataFrame(
        [("P001",)],
        ["product_id"]
    )

    with pytest.raises(ValueError):
        validate_required_columns(
            df,
            ["product_id", "category"]
        )