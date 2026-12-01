import pytest
from src.transformations import transform_orders, transform_products
from pyspark.sql import SparkSession
from datetime import date

@pytest.fixture(scope="session")
def spark():
    return SparkSession.getActiveSession()

def test_order_date_conversion(spark):
    df= spark.createDataFrame([("21/9/2026","25/9/2026",67.89)],["order_date","ship_date","profit"])
    result = transform_orders(df).first()

    assert result.order_date == date(2026, 9, 21)
    assert result.ship_date == date(2026, 9, 25)
    assert result.profit == 67.89


def test_profit_rounding(spark):
    df= spark.createDataFrame([("21/9/2026","25/9/2026",63.698)],["order_date","ship_date","profit"])
    result = transform_orders(df).first()

    assert result.profit == 63.70


def test_product_price_conversion(spark):
    df = spark.createDataFrame(
        [("P001", "81.882")],
        ["product_id", "price_per_product"]
    )

    result = transform_products(df)

    assert dict(result.dtypes)["price_per_product"] == "double"


def test_product_data_preservation(spark):
    df = spark.createDataFrame(
        [
            ("P001", "Furniture", "Chairs", "Chair A",
             "New York", "81.882"),
            ("P001", "Furniture", "Chairs", "Chair A",
             "California", "95.50"),
            ("P002", "Technology", "Accessories", "Keyboard",
             "Texas", "72.99")
        ],
        [
            "product_id",
            "category",
            "sub_category",
            "product_name",
            "state",
            "price_per_product"
        ]
    )