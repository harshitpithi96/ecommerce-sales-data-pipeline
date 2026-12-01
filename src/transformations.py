from pyspark.sql import DataFrame
from pyspark.sql.functions import to_date, col, round

def transform_orders(df:DataFrame) -> DataFrame:
    """ Convert dates and standardize profit precision """
    
    return df.withColumns({
        "order_date": to_date("order_date","d/M/yyyy"),
        "ship_date": to_date("ship_date","d/M/yyyy"),
        "profit": round("profit",2)
    })


def transform_products(df: DataFrame) -> DataFrame:
    return df

