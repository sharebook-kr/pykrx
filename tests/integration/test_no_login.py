"""KRX statistics need no login since 2026-12-25. These tests use no network."""

import os
import subprocess
import sys

import pytest
import requests

from pykrx.website.comm import webio


class _Post(webio.Post):
    url = "https://data.krx.co.kr/comm/bldAttendant/getJsonData.cmd"


class _Get(webio.Get):
    url = "https://data.krx.co.kr/comm/bldAttendant/executeForResourceBundle.cmd"


@pytest.fixture
def sent(monkeypatch):
    """Record outgoing requests instead of sending them."""
    urls = []

    def fake_request(self, method, url, **kwargs):
        urls.append((self, url))
        return requests.Response()

    monkeypatch.setattr(requests.Session, "request", fake_request)
    return urls


def test_import_sends_no_request_even_with_credentials():
    code = (
        "import requests\n"
        "def fail(*args, **kwargs):\n"
        "    raise AssertionError('request sent during import')\n"
        "requests.Session.request = fail\n"
        "import pykrx.website.comm.webio\n"
    )
    result = subprocess.run(
        [sys.executable, "-c", code],
        env={**os.environ, "KRX_ID": "dummy", "KRX_PW": "dummy"},
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout == ""


@pytest.mark.parametrize("io_class", [_Get, _Post])
def test_read_sends_only_the_data_request(monkeypatch, sent, io_class):
    monkeypatch.setenv("KRX_ID", "dummy")
    monkeypatch.setenv("KRX_PW", "dummy")

    io_class().read(bld="x")

    assert [url for _, url in sent] == [io_class.url]


@pytest.mark.parametrize("io_class", [_Get, _Post])
def test_read_uses_custom_session(monkeypatch, sent, io_class):
    session = requests.Session()
    monkeypatch.setattr(webio, "_session", None)  # restored after the test
    webio.set_session(session)

    io_class().read(bld="x")

    assert webio.get_session() is session
    assert [used for used, _ in sent] == [session]
