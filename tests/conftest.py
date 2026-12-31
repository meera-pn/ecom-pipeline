"""Small made-up data set with the same columns as Olist."""
import pandas as pd
import pytest

from src.config import load_config
from src.transform import get_spark

DAYS = ["2017-11-24", "2017-11-25", "2017-11-26"]


def sample_tables():
    orders, items, payments, reviews, customers = [], [], [], [], []
    for d, day in enumerate(DAYS):
        for n in range(3):
            oid, cid = f"o{d}{n}", f"c{d}{n}"
            delivered = "2017-12-20 10:00:00" if n == 0 else "2017-12-01 10:00:00"
            orders.append([oid, cid, "delivered", f"{day} 1{n}:00:00", f"{day} 12:00:00",
                           f"{day} 13:00:00", delivered, "2017-12-10 00:00:00"])
            for i in range(1, n + 2):
                items.append([oid, str(i), f"p{i}", f"s{n}", f"{day} 23:00:00", f"{10 * i}.50", "5.00"])
            payments.append([oid, "1", "credit_card", "1", "100.00"])
            reviews.append([f"r{oid}", oid, "5", None, None, f"{day} 00:00:00", f"{day} 00:00:00"])
            customers.append([cid, f"u{cid}", "01310", "sao paulo", "SP"])

    def frame(columns, rows):
        return pd.DataFrame(rows, columns=columns.split(","))

    return {
        "orders": frame("order_id,customer_id,order_status,order_purchase_timestamp,order_approved_at,"
                        "order_delivered_carrier_date,order_delivered_customer_date,"
                        "order_estimated_delivery_date", orders),
        "order_items": frame("order_id,order_item_id,product_id,seller_id,shipping_limit_date,price,"
                             "freight_value", items),
        "payments": frame("order_id,payment_sequential,payment_type,payment_installments,payment_value", payments),
        "reviews": frame("review_id,order_id,review_score,review_comment_title,review_comment_message,"
                         "review_creation_date,review_answer_timestamp", reviews),
        "customers": frame("customer_id,customer_unique_id,customer_zip_code_prefix,customer_city,"
                           "customer_state", customers),
        "products": frame("product_id,product_category_name,product_name_lenght,product_description_lenght,"
                          "product_photos_qty,product_weight_g,product_length_cm,product_height_cm,"
                          "product_width_cm",
                          [["p1", "beleza_saude", "1", "1", "1", "100", "10", "10", "10"],
                           ["p2", None, None, None, None, None, None, None, None],
                           ["p3", "brinquedos", "1", "1", "1", "300", "10", "10", "10"]]),
        "sellers": frame("seller_id,seller_zip_code_prefix,seller_city,seller_state",
                         [[f"s{n}", "04001", "Sao Paulo ", "sp"] for n in range(3)]),
        "geolocation": frame("geolocation_zip_code_prefix,geolocation_lat,geolocation_lng,"
                             "geolocation_city,geolocation_state", [["01310", "-23.5", "-46.6", "sao paulo", "SP"]]),
        "category_translation": frame("product_category_name,product_category_name_english",
                                      [["beleza_saude", "health_beauty"], ["brinquedos", "toys"]]),
    }


@pytest.fixture
def cfg(tmp_path):
    """A config that points at temporary folders filled with the sample CSVs."""
    cfg = load_config()
    cfg["paths"] = {
        "source": tmp_path / "source",
        "raw": tmp_path / "raw",
        "curated": tmp_path / "curated",
        "warehouse": tmp_path / "warehouse" / "test.duckdb",
    }
    cfg["paths"]["source"].mkdir()
    for name, df in sample_tables().items():
        df.to_csv(cfg["paths"]["source"] / cfg["source_files"][name], index=False)
    return cfg


@pytest.fixture(scope="session")
def spark():
    session = get_spark(load_config())
    yield session
    session.stop()
