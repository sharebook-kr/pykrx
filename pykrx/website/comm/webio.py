from abc import abstractmethod

import requests

# Optional user-supplied session (e.g. for proxies). KRX statistics are served
# without login since 2026-12-25, so no session is created by default.
_session: requests.Session | None = None


def set_session(session: requests.Session | None) -> None:
    """Set the session used for every request. None restores the default."""
    global _session
    _session = session


def get_session() -> requests.Session | None:
    """Return the session set by set_session(), or None."""
    return _session


class Get:
    def __init__(self):
        self.headers = {
            "User-Agent": "Mozilla/5.0",
            "Referer": "https://data.krx.co.kr/contents/MDC/MDI/outerLoader/index.cmd",
            "X-Requested-With": "XMLHttpRequest",
        }

    def read(self, **params):
        client = requests if _session is None else _session
        return client.get(self.url, headers=self.headers, params=params)

    @property
    @abstractmethod
    def url(self):
        return NotImplementedError


class Post:
    def __init__(self, headers=None):
        self.headers = {
            "User-Agent": "Mozilla/5.0",
            "Referer": "https://data.krx.co.kr/contents/MDC/MDI/outerLoader/index.cmd",
            "X-Requested-With": "XMLHttpRequest",
        }
        if headers is not None:
            self.headers.update(headers)

    def read(self, **params):
        client = requests if _session is None else _session
        return client.post(self.url, headers=self.headers, data=params)

    @property
    @abstractmethod
    def url(self):
        return NotImplementedError
