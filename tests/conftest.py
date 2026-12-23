"""모든 테스트에 적용한다. 테스트는 네트워크를 쓰지 않고 사용자의 설정도 읽지 않는다."""

import pytest


@pytest.fixture(autouse=True)
def no_network(monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(_: str) -> None:
        pytest.fail("테스트가 외부에 요청하려고 함")

    monkeypatch.setattr("ingestion.http._request", refuse)
    monkeypatch.delenv("LENS_WEATHER_LOCATION", raising=False)
    monkeypatch.delenv("LENS_OFFLINE", raising=False)
