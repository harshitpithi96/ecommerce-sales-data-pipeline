import pytest
from datetime import date
from pyspark.sql import SparkSession
from pyspark.sql.functions import sum
from src.aggregations import aggregate_profit


@pytest.fixture(scope="session")
def spark():
    return SparkSession.getActiveSession()


def test_year_extraction(spark):
    df = spark.createDataFrame(
        [
            (date(2017, 9, 14), "Furniture",
             "Chairs", "C001", "John Smith", 100.0)
        ],
        [
            "order_date", "category", "sub_category",
            "customer_id", "customer_name", "profit"
        ]
    )
    result = aggregate_profit(df)
    assert result.first().year == 2017


def test_profit_aggregation(spark):
    df = spark.createDataFrame(
        [
            (date(2017, 1, 10), "Furniture",
             "Chairs", "C001", "John Smith", 100.0),

            (date(2017, 3, 15), "Furniture",
             "Chairs", "C001", "John Smith", 50.0)
        ],
        [
            "order_date", "category", "sub_category",
            "customer_id", "customer_name", "profit"
        ]
    )

    result = aggregate_profit(df)

    assert result.count() == 1
    assert result.first().total_profit == 150.0


def test_aggregation_grain(spark):
    df = spark.createDataFrame(
        [
            (date(2017, 1, 10), "Furniture",
             "Chairs", "C001", "John Smith", 100.0),

            (date(2016, 1, 10), "Furniture",
             "Chairs", "C001", "John Smith", 100.0),

            (date(2017, 1, 10), "Furniture",
             "Tables", "C001", "John Smith", 100.0),

            (date(2017, 1, 10), "Technology",
             "Phones", "C001", "John Smith", 100.0),

            (date(2017, 1, 10), "Furniture",
             "Chairs", "C002", "John Smith", 100.0)
        ],
        [
            "order_date", "category", "sub_category",
            "customer_id", "customer_name", "profit"
        ]
    )

    result = aggregate_profit(df)

    assert result.count() == 5


def test_null_customer_name(spark):
    df = spark.createDataFrame(
        [
            (date(2017, 1, 10), "Furniture",
             "Chairs", "C001", None, 100.0),

            (date(2017, 3, 15), "Furniture",
             "Chairs", "C001", None, 50.0),

            (date(2017, 1, 10), "Furniture",
             "Chairs", "C002", "John Smith", 200.0)
        ],
        [
            "order_date", "category", "sub_category",
            "customer_id", "customer_name", "profit"
        ]
    )

    result = aggregate_profit(df)

    row = result.where("customer_id = 'C001'").first()

    assert row is not None
    assert row.customer_name is None
    assert row.total_profit == 150.0
    assert result.count() == 2


def test_profit_reconciliation(spark):
    df = spark.createDataFrame(
        [
            (date(2017, 1, 10), "Furniture",
             "Chairs", "C001", "John Smith", 63.69),

            (date(2017, 3, 15), "Furniture",
             "Chairs", "C001", "John Smith", 14.92),

            (date(2017, 4, 20), "Technology",
             "Phones", "C002", "Jane Smith", -10.25)
        ],
        [
            "order_date", "category", "sub_category",
            "customer_id", "customer_name", "profit"
        ]
    )

    result = aggregate_profit(df)

    source_profit = df.agg(sum("profit")).first()[0]

    aggregated_profit = result.agg(
        sum("total_profit")
    ).first()[0]

    assert round(source_profit, 2) == round(aggregated_profit, 2)