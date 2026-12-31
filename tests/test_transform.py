from decimal import Decimal

from src.transform import build_dim_date, build_dim_product, build_dim_seller, build_fact_order_items
from tests.conftest import sample_tables


def to_spark(spark, name, extra_rows=()):
    df = sample_tables()[name]
    rows = [tuple(None if v != v else v for v in row) for row in df.itertuples(index=False)]
    schema = ", ".join(f"{column} string" for column in df.columns)
    return spark.createDataFrame(rows + list(extra_rows), schema)


def test_dim_seller_cleans_and_dedupes(spark):
    duplicate = ("s0", "04001", "Sao Paulo ", "sp")
    rows = build_dim_seller(to_spark(spark, "sellers", [duplicate])).orderBy("seller_id").collect()
    assert [r.seller_id for r in rows] == ["s0", "s1", "s2"]
    assert (rows[0].city, rows[0].state, rows[0].zip_prefix) == ("sao paulo", "SP", "04001")


def test_dim_product_translates_and_fills_category(spark):
    out = build_dim_product(to_spark(spark, "products"), to_spark(spark, "category_translation"))
    categories = {r.product_id: r.category for r in out.collect()}
    assert categories == {"p1": "health_beauty", "p2": "unknown", "p3": "toys"}


def test_fact_has_one_typed_row_per_order_item(spark):
    items = sample_tables()["order_items"]
    exact_duplicate = tuple(items.iloc[0])
    fact = build_fact_order_items(
        to_spark(spark, "orders"),
        to_spark(spark, "order_items", [exact_duplicate]),
        to_spark(spark, "customers"),
    )
    assert fact.count() == len(items)
    first = fact.filter("order_id = 'o00'").first()
    assert first.order_item_id == 1
    assert first.price == Decimal("10.50")
    assert first.date_key == 20171124
    assert first.is_late is True
    assert fact.filter("order_id = 'o01'").first().is_late is False


def test_dim_date(spark):
    fact = build_fact_order_items(
        to_spark(spark, "orders"), to_spark(spark, "order_items"), to_spark(spark, "customers")
    )
    days = {r.date_key: r for r in build_dim_date(fact).collect()}
    assert len(days) == 3
    assert days[20171124].day_name == "Friday"
    assert days[20171125].is_weekend is True
