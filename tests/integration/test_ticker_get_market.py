import pandas as pd
import pytest

from pykrx.website.krx.etx.ticker import EtxTicker
from pykrx.website.krx.market.ticker import IndexTicker


def test_index_ticker_get_market_returns_market():
    instance = object.__new__(IndexTicker)
    instance.df = pd.DataFrame(
        {
            "지수명": ["코스피", "코스닥"],
            "기준일": ["19800104", "19960701"],
            "그룹": ["1", "2"],
            "시장": ["KOSPI", "KOSDAQ"],
        },
        index=pd.Index(["1001", "2001"], name="티커"),
    )

    assert instance.get_market("1001") == "KOSPI"
    assert instance.get_market("2001") == "KOSDAQ"


def test_index_ticker_get_market_unknown_ticker_raises_key_error():
    instance = object.__new__(IndexTicker)
    instance.df = pd.DataFrame(
        {
            "지수명": ["코스피"],
            "기준일": ["19800104"],
            "그룹": ["1"],
            "시장": ["KOSPI"],
        },
        index=pd.Index(["1001"], name="티커"),
    )

    with pytest.raises(KeyError):
        instance.get_market("9999")


def test_etx_ticker_get_market_returns_market():
    instance = object.__new__(EtxTicker)
    instance.df = pd.DataFrame(
        {
            "isin": ["KR7069500007", "KR7580011000"],
            "종목명": ["KODEX 200", "샘플 ETN"],
            "상장일": ["20021014", "20200101"],
            "시장": ["ETF", "ETN"],
        },
        index=pd.Index(["069500", "580011"], name="ticker"),
    )

    assert instance.get_market("069500") == "ETF"
    assert instance.get_market("580011") == "ETN"


def test_etx_ticker_get_market_unknown_ticker_raises_key_error():
    instance = object.__new__(EtxTicker)
    instance.df = pd.DataFrame(
        {
            "isin": ["KR7069500007"],
            "종목명": ["KODEX 200"],
            "상장일": ["20021014"],
            "시장": ["ETF"],
        },
        index=pd.Index(["069500"], name="ticker"),
    )

    with pytest.raises(KeyError):
        instance.get_market("999999")
