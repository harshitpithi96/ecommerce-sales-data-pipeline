import pytest
from src.transformations import (
    transform_orders,
    transform_products,
    clean_customer_name,
    clean_phone_number,
    clean_postal_code,
    transform_customers,
    enrich_orders_with_products
)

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


def test_customer_name_numeric_cleaning(spark):
    df = spark.createDataFrame(
        [
            ("C001", "Gary567 Hansen"),
            ("C002", "Mitch Willin0009gham"),
            ("C003", "5467Ben Wallace")
        ],
        ["customer_id", "customer_name"]
    )

    result = clean_customer_name(df)

    actual = [
    row.customer_name
    for row in result.orderBy("customer_id").collect()
    ]
    
    expected = ["Gary Hansen", "Mitch Willingham", "Ben Wallace"]
    assert actual == expected


def test_customer_name_special_characters(spark):
    df = spark.createDataFrame(
        [
            ("C001", "Pete@#$ Takahito"),
            ("C002", "Tam&^*ara Willing___)ham"),
            ("C003", "John Hus<>><>ton")
        ],
        ["customer_id", "customer_name"]
    )

    result = clean_customer_name(df)

    actual = [
    row.customer_name
    for row in result.orderBy("customer_id").collect()
    ]

    expected = ["Pete Takahito", "Tamara Willingham", "John Huston"]
    assert actual == expected


def test_customer_name_whitespace(spark):
    df = spark.createDataFrame(
        [
            ("C001", "   Dorothy Wardle"),
            ("C002", "Elpida Rittenbach   "),
            ("C003", "Shahi    Hopkins")
        ],
        ["customer_id", "customer_name"]
    )

    result = clean_customer_name(df)
    
    actual = [
    row.customer_name
    for row in result.orderBy("customer_id").collect()
    ]

    expected = ["Dorothy Wardle", "Elpida Rittenbach", "Shahi Hopkins"]
    assert actual == expected


def test_customer_name_null_handling(spark):
    df = spark.createDataFrame(
        [
            ("C001", None),
            ("C002", "John Smith")
        ],
        ["customer_id", "customer_name"]
    )

    result = clean_customer_name(df)

    row = result.where("customer_id = 'C001'").first()

    assert row is not None
    assert row.customer_name is None
    assert result.count() == df.count()


def test_customer_name_valid_characters(spark):
    df = spark.createDataFrame(
        [
            ("C001", "Peter Bühler"),
            ("C002", "Mary O'Rourke"),
            ("C003", "Neil Französisch"),
            ("C004", "Jean-Pierre Smith")
        ],
        ["customer_id", "customer_name"]
    )

    result = clean_customer_name(df)

    actual = result.orderBy("customer_id").collect()
    expected = df.orderBy("customer_id").collect()

    assert actual == expected


def test_phone_number_normalization(spark):
    df = spark.createDataFrame(
        [
            ("C001", "7185624866"),
            ("C002", "(718)562-4866"),
            ("C003", "718.562.4866"),
            ("C004", "718-562-4866")
        ],
        ["customer_id", "phone"]
    )

    result = clean_phone_number(df)

    actual = [
        row.phone
        for row in result.orderBy("customer_id").collect()
    ]

    expected = ["7185624866"] * 4

    assert actual == expected


def test_phone_country_prefix(spark):
    df = spark.createDataFrame(
        [
            ("C001", "001-718-562-4866"),
            ("C002", "001-718-562-4866x123")
        ],
        ["customer_id", "phone"]
    )

    result = clean_phone_number(df)

    actual = [
        row.phone
        for row in result.orderBy("customer_id").collect()
    ]

    expected = ["7185624866"] * 2

    assert actual == expected


def test_invalid_phone_numbers(spark):
    df = spark.createDataFrame(
        [
            ("C001", "#ERROR!"),
            ("C002", "-6181"),
            ("C003", "563679462"),
            ("C004", ""),
            ("C005", "   "),
            ("C006", "ABC7185624866")
        ],
        ["customer_id", "phone"]
    )

    result = clean_phone_number(df)

    assert result.where("phone IS NULL").count() == 6
    assert result.count() == df.count()


def test_phone_null_handling(spark):
    df = spark.createDataFrame(
        [
            ("C001", None),
            ("C002", "7185624866")
        ],
        ["customer_id", "phone"]
    )

    result = clean_phone_number(df)

    row = result.where("customer_id = 'C001'").first()

    assert row is not None
    assert row.phone is None


def test_postal_code_padding(spark):
    df = spark.createDataFrame(
        [
            ("C001", "8701"),
            ("C002", "2038"),
            ("C003", "7501")
        ],
        ["customer_id", "postal_code"]
    )

    result = clean_postal_code(df)

    actual = [
        row.postal_code
        for row in result.orderBy("customer_id").collect()
    ]

    expected = ["08701", "02038", "07501"]

    assert actual == expected


def test_postal_code_preservation(spark):
    df = spark.createDataFrame(
        [
            ("C001", "05408"),
            ("C002", "80027")
        ],
        ["customer_id", "postal_code"]
    )

    result = clean_postal_code(df)

    actual = result.orderBy("customer_id").collect()
    expected = df.orderBy("customer_id").collect()

    assert actual == expected


def test_postal_code_null_handling(spark):
    df = spark.createDataFrame(
        [
            ("C001", None),
            ("C002", "80027")
        ],
        ["customer_id", "postal_code"]
    )

    result = clean_postal_code(df)

    row = result.where("customer_id = 'C001'").first()

    assert row is not None
    assert row.postal_code is None


def test_customer_transformation(spark):
    df = spark.createDataFrame(
        [
            (
                "C001",
                "  Gary567 Hansen ",
                "001-718-562-4866x123",
                "8701"
            )
        ],
        [
            "customer_id",
            "customer_name",
            "phone",
            "postal_code"
        ]
    )

    result = transform_customers(df)

    row = result.first()

    assert row.customer_name == "Gary Hansen"
    assert row.phone == "7185624866"
    assert row.postal_code == "08701"
    assert row.customer_id == "C001"


def test_exact_product_match(spark):
    orders_df = spark.createDataFrame(
        [
            (1, "OFF-EN-10001539", 10.97)
        ],
        ["row_id", "product_id", "profit"]
    )

    products_df = spark.createDataFrame(
        [
            ("OFF-EN-10001539", "Office Supplies", "Envelopes")
        ],
        ["product_id", "category", "sub_category"]
    )

    result = enrich_orders_with_products(
        orders_df, products_df
    )

    row = result.first()

    assert row.category == "Office Supplies"
    assert row.sub_category == "Envelopes"
    assert result.count() == 1


def test_product_prefix_fallback(spark):
    orders_df = spark.createDataFrame(
        [
            (1, "OFF-EN-10001539", 10.97)
        ],
        ["row_id", "product_id", "profit"]
    )

    products_df = spark.createDataFrame(
        [
            ("OFF-EN-10001000", "Office Supplies", "Envelopes")
        ],
        ["product_id", "category", "sub_category"]
    )

    result = enrich_orders_with_products(
        orders_df, products_df
    )

    row = result.first()

    assert row.category == "Office Supplies"
    assert row.sub_category == "Envelopes"
    assert row.product_id == "OFF-EN-10001539"
    assert result.count() == 1


def test_duplicate_product_handling(spark):
    orders_df = spark.createDataFrame(
        [
            (1, "OFF-EN-10001539", 10.97),
            (2, "OFF-EN-10009999", 20.00)
        ],
        ["row_id", "product_id", "profit"]
    )

    products_df = spark.createDataFrame(
        [
            ("OFF-EN-10001539", "Office Supplies", "Envelopes"),
            ("OFF-EN-10001539", "Office Supplies", "Envelopes"),
            ("OFF-EN-10001000", "Office Supplies", "Envelopes")
        ],
        ["product_id", "category", "sub_category"]
    )

    result = enrich_orders_with_products(
        orders_df, products_df
    )

    assert result.count() == orders_df.count()

    assert result.where(
        "category = 'Office Supplies' AND sub_category = 'Envelopes'"
    ).count() == 2