"""모든 테스트에 적용한다. 네트워크를 쓰지 않고, 사용자의 설정과 리포트를 건드리지 않는다."""

from pathlib import Path

import pytest


@pytest.fixture(autouse=True)
def no_network(monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(_: str) -> None:
        pytest.fail("테스트가 외부에 요청하려고 함")

    monkeypatch.setattr("ingestion.http._request", refuse)
    monkeypatch.delenv("LENS_WEATHER_LOCATION", raising=False)
    monkeypatch.delenv("LENS_OFFLINE", raising=False)


@pytest.fixture(autouse=True)
def report_folder(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    folder = tmp_path / "reports"
    monkeypatch.setattr("reports.page.OUTPUT_DIR", folder)
    return folder
