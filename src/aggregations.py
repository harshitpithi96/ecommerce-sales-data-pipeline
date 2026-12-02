from pyspark.sql import DataFrame


def aggregate_profit(df: DataFrame) -> DataFrame:
    return df