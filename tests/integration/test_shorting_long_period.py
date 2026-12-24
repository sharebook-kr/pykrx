from unittest.mock import Mock, patch

import pandas as pd
import pytest

from pykrx import stock
from pykrx.website.comm.webio import Post

BY_TICKER = {
    "CVSRTSELL_TRDVOL": "1,000",
    "CVSRTSELL_TRDVAL": "3,000",
    "ACC_TRDVOL": "10,000",
    "ACC_TRDVAL": "30,000",
    "TRDVOL_WT": "10.00",
    "TRDVAL_WT": "10.00",
    "STR_CONST_VAL1": "2,000",
    "STR_CONST_VAL2": "4,000",
}
BALANCE = {
    "BAL_QTY": "5",
    "LIST_SHRS": "100",
    "BAL_AMT": "7",
    "MKTCAP": "700",
    "BAL_RTO": "5.00",
}
BY_INVESTOR = {f"STR_CONST_VAL{i}": "1,000" for i in range(1, 6)}


@pytest.fixture
def krx_mock():
    """요청한 기간의 영업일마다 한 행을 최신 날짜부터 돌려주는 가짜 서버"""

    requests = []

    def _install(row, date_key="TRD_DD"):
        def read(self, **params):
            requests.append((params["strtDd"], params["endDd"]))
            days = pd.bdate_range(params["strtDd"], params["endDd"])[::-1]
            rows = [{date_key: day.strftime("%Y/%m/%d"), **row} for day in days]
            return Mock(json=lambda: {"OutBlock_1": rows})

        patcher = patch.object(Post, "read", read)
        patcher.start()
        patchers.append(patcher)
        return requests

    patchers = [
        patch(
            "pykrx.website.krx.market.wrap.get_stock_ticker_isin",
            return_value="KR7005930003",
        ),
    ]
    for patcher in patchers:
        patcher.start()
    yield _install
    for patcher in patchers:
        patcher.stop()


@pytest.mark.parametrize(
    "func, target, row, date_key",
    [
        (stock.get_shorting_status_by_date, "005930", BY_TICKER, "TRD_DD"),
        (stock.get_shorting_volume_by_date, "005930", BY_TICKER, "TRD_DD"),
        (stock.get_shorting_value_by_date, "005930", BY_TICKER, "TRD_DD"),
        (stock.get_shorting_balance_by_date, "005930", BALANCE, "RPT_DUTY_OCCR_DD"),
        (stock.get_shorting_investor_volume_by_date, "KOSPI", BY_INVESTOR, "TRD_DD"),
        (stock.get_shorting_investor_value_by_date, "KOSPI", BY_INVESTOR, "TRD_DD"),
    ],
)
def test_period_over_two_years(krx_mock, func, target, row, date_key):
    requests = krx_mock(row, date_key)

    df = func("20210104", "20231229", target)

    # 종료 일자 기준 최근 2년만 한 번에 조회한다.
    assert requests == [("20211229", "20231229")]
    pd.testing.assert_index_equal(
        df.index, pd.bdate_range("20211229", "20231229"), check_names=False, exact=False
    )


@pytest.mark.parametrize("fromdate", ["20211229", "20230102"])
def test_period_within_two_years_is_unchanged(krx_mock, fromdate):
    requests = krx_mock(BY_TICKER)

    stock.get_shorting_volume_by_date(fromdate, "20231229", "005930")

    assert requests == [(fromdate, "20231229")]


@pytest.mark.parametrize("fromdate", ["20230102", "20210104"])
def test_unreported_balance_is_dropped(fromdate):
    """최근 이틀의 잔고가 미집계("-")면 조회 기간과 관계없이 제외한다"""

    unreported = {"2023/12/28", "2023/12/29"}

    def read(self, **params):
        days = pd.bdate_range(params["strtDd"], params["endDd"])[::-1]
        rows = [{"TRD_DD": day.strftime("%Y/%m/%d"), **BY_TICKER} for day in days]
        for row in rows:
            if row["TRD_DD"] in unreported:
                row.update(STR_CONST_VAL1="-", STR_CONST_VAL2="-")
        return Mock(json=lambda: {"OutBlock_1": rows})

    with (
        patch.object(Post, "read", read),
        patch(
            "pykrx.website.krx.market.wrap.get_stock_ticker_isin",
            return_value="KR7005930003",
        ),
    ):
        df = stock.get_shorting_status_by_date(fromdate, "20231229", "005930")

    assert df.index[-1] == pd.Timestamp("2023-12-27")
    assert (df["잔고수량"] == 2000).all()
