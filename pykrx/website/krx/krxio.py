import time
from abc import abstractmethod

import pandas as pd

from pykrx.website.comm.webio import Get, Post


class KrxFutureIo(Get):
    @property
    def url(self):
        return "https://data.krx.co.kr/comm/bldAttendant/executeForResourceBundle.cmd"

    def read(self, **params):
        resp = super().read(**params)
        return resp.json()

    @property
    @abstractmethod
    def fetch(self, **params):
        return NotImplementedError


class KrxWebIo(Post):
    # 응답 JSON에서 데이터 목록이 담긴 키. 2년이 넘는 기간을 나눠 조회한 뒤
    # 결과를 합칠 때 사용한다.
    output_key = "output"

    def read(self, **params):
        params.update(bld=self.bld)
        if "strtDd" in params and "endDd" in params:
            dt_s = pd.to_datetime(params["strtDd"])
            dt_e = pd.to_datetime(params["endDd"])
            delta = pd.to_timedelta("730 days")

            result = None
            while dt_s + delta < dt_e:
                dt_tmp = dt_s + delta
                params["strtDd"] = dt_s.strftime("%Y%m%d")
                params["endDd"] = dt_tmp.strftime("%Y%m%d")
                dt_s += delta + pd.to_timedelta("1 days")
                resp = super().read(**params)
                if result is None:
                    result = resp.json()
                else:
                    result[self.output_key] += resp.json()[self.output_key]

                # 초당 2년 데이터 조회
                time.sleep(1)

            if dt_s <= dt_e:
                params["strtDd"] = dt_s.strftime("%Y%m%d")
                params["endDd"] = dt_e.strftime("%Y%m%d")
                resp = super().read(**params)

                if result is not None:
                    result[self.output_key] += resp.json()[self.output_key]
                else:
                    result = resp.json()
            return result
        else:
            resp = super().read(**params)
            return resp.json()

    @property
    def url(self):
        return "https://data.krx.co.kr/comm/bldAttendant/getJsonData.cmd"

    @property
    @abstractmethod
    def bld(self):
        return NotImplementedError

    @bld.setter
    def bld(self, val):
        pass

    @property
    @abstractmethod
    def fetch(self, **params):
        return NotImplementedError
