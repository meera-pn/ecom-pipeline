"""Each check passes on a clean sample and fails on a bad one."""
import pandas as pd
import pytest

from src import quality as q


def clean():
    return pd.DataFrame({"order_id": ["a", "a", "b"], "order_item_id": [1, 2, 1], "price": [10.0, 0.0, 5.5]})


def test_clean_data_passes_every_check():
    df = clean()
    q.check_no_null_order_ids(df)
    q.check_unique_order_items(df)
    q.check_row_counts(df, df.copy())
    q.check_no_negative_prices(df)


def test_null_order_id_fails():
    df = clean()
    df.loc[0, "order_id"] = None
    with pytest.raises(q.DataQualityError, match="null order_id"):
        q.check_no_null_order_ids(df)


def test_duplicate_key_fails():
    df = clean()
    df.loc[1, "order_item_id"] = 1
    with pytest.raises(q.DataQualityError, match="duplicate"):
        q.check_unique_order_items(df)


def test_row_count_mismatch_fails():
    with pytest.raises(q.DataQualityError, match="mismatch"):
        q.check_row_counts(clean().iloc[:2], clean())


@pytest.mark.parametrize("price", [-1.0, None])
def test_bad_price_fails(price):
    df = clean()
    df.loc[0, "price"] = price
    with pytest.raises(q.DataQualityError, match="price"):
        q.check_no_negative_prices(df)
