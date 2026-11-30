from unittest.mock import patch

import pandas as pd
import pytest

from pykrx import stock

FAKE_DF = pd.DataFrame(
    {"종가": [1], "시가총액": [1], "거래량": [1], "거래대금": [1], "상장주식수": [1]},
    index=["005930"],
)


@pytest.fixture
def krx_mock():
    with patch.object(
        stock.stock_api.krx, "get_market_cap_by_ticker", return_value=FAKE_DF
    ) as mock:
        yield mock


def test_ascending_keyword_is_accepted(krx_mock):
    stock.get_market_cap_by_ticker("20210104", ascending=True)
    krx_mock.assert_called_once_with("20210104", "ALL", True)


def test_ascending_keyword_via_dispatcher(krx_mock):
    stock.get_market_cap("20210104", ascending=True)
    krx_mock.assert_called_once_with("20210104", "ALL", True)


def test_ascending_positional_is_unchanged(krx_mock):
    stock.get_market_cap_by_ticker("20210104", "KOSPI", True)
    krx_mock.assert_called_once_with("20210104", "KOSPI", True)


def test_acending_keyword_still_works_with_deprecation_warning(krx_mock):
    with pytest.warns(DeprecationWarning, match="ascending"):
        stock.get_market_cap_by_ticker("20210104", acending=True)
    krx_mock.assert_called_once_with("20210104", "ALL", True)
