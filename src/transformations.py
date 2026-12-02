from pyspark.sql import DataFrame
from pyspark.sql.functions import to_date, col, round, regexp_replace, trim, lpad, when, lower, split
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
    r"""
    Remove unwanted characters and normalize customer names.

    Use Unicode character properties instead of [a-zA-Z]
    because customer names contain accented letters such
    as ü, ä and ö (e.g., Peter Bühler and Anna Häberlin).

    An ASCII-based regex would remove these valid characters.

    \p{L} preserves Unicode letters.
    \p{M} preserves Unicode combining marks.

    Spaces, apostrophes and hyphens are preserved as they
    can be legitimate parts of customer names.

    The negated character class removes all other characters,
    including unwanted digits and special characters.
    """

    name = regexp_replace(
        col("customer_name"), r"[^\p{L}\p{M} '-]", ""
    )

    # Replace multiple consecutive spaces with a single space.
    name = regexp_replace(name, r" {2,}", " ")

    # Remove trailing and leading spaces.
    name = trim(name)

    return df.withColumn("customer_name", name)


def clean_phone_number(df: DataFrame) -> DataFrame:

    """
    Example orignal phone no :001-718-562-4866x0406 
    now after x it is an extension 
    extension : 0406
    prefix : 001 
    Remove formatting: 7185624866
    count: 10
    phone number : 7185624866
    Here +1 is the calling code for US since all the ustomers are form US and here we keep the extension 
    because it provides a useful information 
    """

    number = split(lower(trim(col("phone"))), "x")[0]
  
    # remove the prefix 001 
    number = regexp_replace(number, r"^001-", "")

     # Remove known phone formatting characters.
    number = regexp_replace(number, r"[(). -]", "")

    return df.withColumn(
        "phone",
        when(number.rlike(r"^[0-9]{10}$"), number)
        .otherwise(None)
    )


def clean_postal_code(df: DataFrame) -> DataFrame:
    """Restore missing leading zeros in postal codes."""

    # Data exploration identified 32 four-digit US postal codes.
    # Based on their geographical locations, we assume that
    # the leading zeros were lost during source data storage.

    # Apply padding only to four-digit numeric postal codes
    # to avoid truncating longer postal codes.
    
    return df.withColumn("postal_code", when(col("postal_code").rlike("^[0-9]{4}$"), lpad("postal_code",5,0))
                                             .otherwise(col("postal_code")))


def transform_customers(df: DataFrame) -> DataFrame:
    df = clean_customer_name(df)
    df = clean_phone_number(df)
    df = clean_postal_code(df)

    return df


def enrich_orders_with_products(
    orders_df: DataFrame,
    products_df: DataFrame
) -> DataFrame:
    return orders_df