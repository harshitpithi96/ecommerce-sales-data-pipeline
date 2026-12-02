from pyspark.sql import DataFrame
from pyspark.sql.functions import year, round, sum

def aggregate_profit(df: DataFrame) -> DataFrame:
    # extract year from order date 

    df = df.withColumn("year", year("order_date"))

    df = df.groupby("year", "category", "sub_category", "customer_id", "customer_name").agg(round(sum("profit"), 2).alias("total_profit"))

    return df