from pyspark.sql import DataFrame
from pyspark.sql.functions import to_date, col, round
from pyspark.sql.types import DoubleType

def transform_orders(df:DataFrame) -> DataFrame:
    """ Convert dates and standardize profit precision """
    
    return df.withColumns({
        "order_date": to_date("order_date","d/M/yyyy"),
        "ship_date": to_date("ship_date","d/M/yyyy"),
        "profit": round("profit",2)
    })


def transform_products(df: DataFrame) -> DataFrame:
    """Convert product price to double while preserving source records"""

    return df.withColumn(
        "price_per_product",
        col("price_per_product").cast(DoubleType())
    )


def clean_customer_name(df: DataFrame) -> DataFrame:
    return df


def clean_phone_number(df: DataFrame) -> DataFrame:
    return df


def clean_postal_code(df: DataFrame) -> DataFrame:
    return df


def transform_customers(df: DataFrame) -> DataFrame:
    return df