import pytest
from pyspark.sql.functions import col, to_date, round
from src.transformations import transform_orders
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


