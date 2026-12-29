"""KRX response field changes seen on 2026-12-29. These tests use no network."""

import pytest
from pandas import DataFrame

from pykrx import stock
from pykrx.website.krx.etx import ticker as etx_ticker
from pykrx.website.krx.etx import wrap as etx_wrap
from pykrx.website.krx.market import wrap as market_wrap


def test_index_fundamental_without_forward_per(monkeypatch):
    rows = DataFrame(
        [["코스피", "5,139.09", "2", "-107.34", "-2.05", "7.10", "1.27", "1.24"]],
        columns=[
            "IDX_NM",
            "CLSPRC_IDX",
            "FLUC_TP_CD",
            "PRV_DD_CMPR",
            "FLUC_RT",
            "WT_PER",
            "WT_STKPRC_NETASST_RTO",
            "DIV_YD",
        ],
    )
    monkeypatch.setattr(
        market_wrap.PER_PBR_배당수익률_전지수, "fetch", lambda self, *args: rows
    )

    df = stock.get_index_fundamental("20261228")

    assert list(df.columns) == ["종가", "등락률", "PER", "PBR", "배당수익률"]
    assert df.loc["코스피"].tolist() == pytest.approx(
        [5139.09, -2.05, 7.10, 1.27, 1.24]
    )


@pytest.mark.parametrize("name_field", ["INVST_NM", "INVST_TP_NM"])
def test_etf_investor_trading_accepts_both_name_fields(monkeypatch, name_field):
    rows = DataFrame(
        [["", "보험", "1,468,568", "510,608", "-957,960", "30", "10", "-20"]],
        columns=[
            "CONV_OBJ_TP_CD",
            name_field,
            "ASK_TRDVOL",
            "BID_TRDVOL",
            "NETBID_TRDVOL",
            "ASK_TRDVAL",
            "BID_TRDVAL",
            "NETBID_TRDVAL",
        ],
    )
    monkeypatch.setattr(etx_wrap, "get_etx_isin", lambda ticker: "KR7069500007")
    monkeypatch.setattr(etx_wrap, "is_etf", lambda ticker: True)
    monkeypatch.setattr(
        etx_wrap.ETF_투자자별거래실적_개별종목_기간합계,
        "fetch",
        lambda self, *args: rows,
    )

    df = stock.get_etf_trading_volume_and_value("20261221", "20261228", "069500")

    assert df.loc["보험"].tolist() == [1468568, 510608, -957960, 30, 10, -20]


def test_etf_listed_in_elw_response_is_only_an_etf(monkeypatch):
    def respond(name, rows):
        df = DataFrame(rows, columns=["ISU_CD", "ISU_SRT_CD", "ISU_ABBRV", "LIST_DD"])
        cls = getattr(etx_ticker, name)
        monkeypatch.setattr(cls, "fetch", lambda self: df)

    etf = ["KR70192L0007", "0192L0", "레버리지 ETF", "2026/05/27"]
    etn = ["KRG580000740", "580074", "샘플 ETN", "2026/01/02"]
    elw = ["KRA581111111", "58J111", "샘플 ELW", "2026/01/02"]
    respond("ETF_전종목기본종목", [etf])
    respond("ETN_전종목기본종목", [etn])
    respond("ELW_전종목기본종목", [etf, etf, etn, elw])

    # object.__new__ bypasses the singleton shared with the other tests.
    instance = object.__new__(etx_ticker.EtxTicker)
    instance.df = instance._get_tickers()

    assert instance.get_ticker("ELW", "20261228") == ["58J111"]
    assert instance.get_market("0192L0") == "ETF"
    assert instance.get_market("580074") == "ETN"
    assert instance.get_name("0192L0") == "레버리지 ETF"


def test_stock_major_changes_warns_and_returns_empty():
    with pytest.warns(UserWarning, match="no longer provides"):
        assert stock.get_stock_major_changes("005930").empty
