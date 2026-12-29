from unittest.mock import patch

import pytest

from pykrx import stock
from pykrx.website.krx.future.core import 파생상품검색

RESPONSE = {
    "output": [
        {"name": "KOSPI 200 Futures", "value": "KRDRVFUK2I"},
        {"name": "EURO STOXX50 Futures", "value": "KRDRVFUEST"},
    ]
}


@pytest.fixture(autouse=True)
def krx_mock():
    with patch.object(파생상품검색, "read", return_value=RESPONSE):
        yield


@pytest.mark.parametrize(
    "ticker, name",
    [("KRDRVFUK2I", "KOSPI 200 Futures"), ("KRDRVFUEST", "EURO STOXX50 Futures")],
)
def test_future_ticker_name(ticker, name):
    assert stock.get_future_ticker_name(ticker) == name


def test_every_listed_ticker_has_a_name():
    names = [stock.get_future_ticker_name(t) for t in stock.get_future_ticker_list()]
    assert names == ["KOSPI 200 Futures", "EURO STOXX50 Futures"]
