"""날씨와 환율 받기. 네트워크 없이 요청 주소, 실패, 노출을 확인한다."""

import io
import json
import shutil
import ssl
import threading
import urllib.error
import zipfile
from collections.abc import Callable, Iterator
from datetime import date, datetime, timedelta
from decimal import Decimal
from functools import partial
from http.client import IncompleteRead
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pytest

from ingestion import fx, http, warehouse, weather
from ingestion.__main__ import main
from ingestion.errors import IngestError, SourceUnavailableError

# 공통 fixture가 막기 전의 실제 함수. 이 컴퓨터 안의 서버에만 쓴다.
REAL_REQUEST = http._request
API = warehouse.REPO_ROOT / "tests" / "fixtures" / "api"
WEATHER = json.loads((API / "weather.json").read_text(encoding="utf-8"))
RATES = (API / "eurofxref-hist.csv").read_text(encoding="utf-8")
SECRETS = ("12.3456", "98.7654", "98.8", "latitude", "open-meteo.com", "비밀")


def yesterday() -> date:
    return datetime.now(ZoneInfo("Asia/Seoul")).date() - timedelta(days=1)


def weather_body(change: Callable[[dict[str, Any]], object] = lambda _: None) -> bytes:
    """2020-01-01부터 어제까지의 응답."""
    data = json.loads(json.dumps(WEATHER))
    count = (yesterday() - weather.START).days + 1
    data["daily"] = {
        "time": [str(weather.START + timedelta(days=i)) for i in range(count)],
        **{name: [1.25] * count for name, *_ in weather._ITEMS},
    }
    change(data)
    return json.dumps(data).encode()


def rates_body(text: str = RATES, name: str = "eurofxref-hist.csv") -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr(name, text)
    return buffer.getvalue()


class Server:
    """``http._request`` 자리에 들어가는 가짜 서버."""

    def __init__(self) -> None:
        self.urls: list[str] = []
        self.answer: bytes | Exception = b""
        self.declared: str | None = None

    def __call__(self, url: str) -> tuple[int, str | None, bytes]:
        self.urls.append(url)
        if isinstance(self.answer, Exception):
            raise self.answer
        return 200, self.declared, self.answer


@pytest.fixture
def server(monkeypatch: pytest.MonkeyPatch) -> Server:
    fake = Server()
    monkeypatch.setattr(http, "_request", fake)
    return fake


@pytest.fixture
def raw(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setenv(warehouse.DUCKDB_PATH_ENV, str(tmp_path / "db" / "lens.duckdb"))
    monkeypatch.setenv(weather.LOCATION_ENV, "12.3456,98.7654")
    monkeypatch.chdir(tmp_path)
    return tmp_path / "raw"


def run(source: str, raw: Path) -> int:
    return main([source, "--raw-dir", str(raw)])


def query(sql: str) -> list[tuple[object, ...]]:
    con = warehouse.connect(read_only=True)
    try:
        return con.execute(sql).fetchall()
    finally:
        con.close()


def files(raw: Path) -> dict[str, bytes]:
    return {str(p.relative_to(raw)): p.read_bytes() for p in raw.rglob("*") if p.is_file()}


def test_requests_contain_nothing_but_fixed_values_and_rounded_location(
    raw: Path, server: Server, capsys: pytest.CaptureFixture[str]
) -> None:
    server.answer = weather_body()
    assert run("weather", raw) == 0
    server.answer = rates_body()
    assert run("fx", raw) == 0
    expected = [
        "https://archive-api.open-meteo.com/v1/archive?latitude=12.3&longitude=98.8"
        f"&start_date=2020-01-01&end_date={yesterday()}"
        "&daily=temperature_2m_mean,temperature_2m_max,temperature_2m_min,"
        "precipitation_sum,snowfall_sum&timezone=Asia/Seoul",
        "https://www.ecb.europa.eu/stats/eurofxref/eurofxref-hist.zip",
    ]
    assert server.urls == expected
    output = capsys.readouterr()
    stored = str(
        query("SELECT * FROM raw.weather_daily") + query("SELECT * FROM raw.fx_rates_daily")
    )
    for secret in SECRETS:
        assert secret not in output.out + output.err + stored

    # 내 기록이 달라져도 요청은 같아야 한다. 기간이나 통화로 생활이 드러나면 안 된다.
    fixtures = warehouse.REPO_ROOT / "tests" / "fixtures"
    shutil.copytree(fixtures / "raw", raw, dirs_exist_ok=True)
    mapping = str(fixtures / "card_mappings")
    assert main(["card", "--raw-dir", str(raw), "--mapping-dir", mapping]) == 0
    assert run("reading", raw) == 0
    inbox = raw.parent / "inbox"
    inbox.mkdir()
    with zipfile.ZipFile(inbox / "export.zip", "w") as archive:
        archive.write(fixtures / "health" / "export.xml", "export.xml")
    assert main(["workout", "--raw-dir", str(raw), "--inbox-dir", str(inbox)]) == 0
    server.answer = weather_body()
    assert run("weather", raw) == 0
    server.answer = rates_body()
    assert run("fx", raw) == 0
    assert server.urls == expected * 2


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("12.3456, 98.7654", ("12.3", "98.8")),
        ("-0.04,-179.96", ("0.0", "-180.0")),
        ("9,0", ("9.0", "0.0")),
        ("0.25,-0.25", ("0.3", "-0.3")),
    ],
)
def test_location_is_rounded(
    monkeypatch: pytest.MonkeyPatch, text: str, expected: tuple[str, str]
) -> None:
    monkeypatch.setenv(weather.LOCATION_ENV, text)
    assert weather._rounded_location() == expected


@pytest.mark.parametrize(
    "text", ["비밀동네", "12.3456", "98.7654,12.3456", "12.3456,198.7654", "nan,1"]
)
def test_bad_location_sends_nothing_and_is_not_shown(
    raw: Path,
    server: Server,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    text: str,
) -> None:
    monkeypatch.setenv(weather.LOCATION_ENV, text)
    assert run("weather", raw) == 1
    error = capsys.readouterr().err
    assert "'위도,경도' 형식" in error
    assert not [secret for secret in SECRETS if secret in error]
    assert server.urls == []


def test_without_location_weather_is_empty_and_nothing_is_sent(
    raw: Path,
    server: Server,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.delenv(weather.LOCATION_ENV)
    assert run("weather", raw) == 0
    assert "날씨를 받지 않았습니다" in capsys.readouterr().out
    assert query("SELECT count(*) FROM raw.weather_daily") == [(0,)]
    assert server.urls == []


@pytest.mark.parametrize("value", ["1", "true", "yes"])
def test_offline_uses_only_stored_responses(
    raw: Path, server: Server, monkeypatch: pytest.MonkeyPatch, value: str
) -> None:
    for source, body in (("weather", weather_body()), ("fx", rates_body())):
        server.answer = body
        assert run(source, raw) == 0
    before = files(raw)
    server.urls.clear()
    warehouse.warehouse_path().unlink()
    monkeypatch.setenv(http.OFFLINE_ENV, value)
    assert run("weather", raw) == 0
    assert run("fx", raw) == 0
    assert query("SELECT count(*) FROM raw.fx_rates_daily") == [(14,)]
    assert query("SELECT max(weather_date) FROM raw.weather_daily") == [(yesterday(),)]
    assert files(raw) == before
    assert server.urls == []
    with pytest.raises(IngestError, match="꺼져 있음"):
        http.get("https://example.invalid", "시험")


def test_same_response_changes_nothing_and_new_values_are_added_as_a_file(
    raw: Path, server: Server
) -> None:
    loaded = "SELECT DISTINCT _loaded_at::VARCHAR FROM raw.weather_daily"
    server.answer = weather_body()
    assert run("weather", raw) == 0
    before, first = files(raw), query(loaded)
    # 응답마다 달라지는 값(처리 시간)은 새 내용이 아니다.
    server.answer = weather_body(lambda data: data.update(generationtime_ms=9.9))
    assert run("weather", raw) == 0
    assert (files(raw), query(loaded)) == (before, first)

    def revise(data: dict[str, Any]) -> None:
        data["daily"]["precipitation_sum"][-1] = 7.125
        data["daily"]["temperature_2m_mean"][-1] = None

    server.answer = weather_body(revise)
    assert run("weather", raw) == 0
    after = files(raw)
    assert len(after) == 2
    assert before.items() <= after.items()
    assert query(
        "SELECT temperature_mean_c, precipitation_mm, snowfall_cm FROM raw.weather_daily "
        "ORDER BY weather_date DESC LIMIT 1"
    ) == [(None, Decimal("7.13"), Decimal("1.25"))]


def test_rates_skip_missing_values_and_old_years(raw: Path, server: Server) -> None:
    server.answer = rates_body()
    assert run("fx", raw) == 0
    assert query(
        "SELECT rate_date::VARCHAR, string_agg(currency, ',' ORDER BY currency) "
        "FROM raw.fx_rates_daily GROUP BY 1 ORDER BY 1 DESC"
    ) == [
        ("2026-12-18", "JPY,KRW"),
        ("2026-12-17", "JPY,KRW,USD"),
        ("2026-02-16", "JPY,KRW,USD"),
        ("2026-02-13", "JPY,KRW,USD"),
        ("2026-01-05", "JPY,KRW,USD"),
    ]


def cut(name: str) -> Callable[[dict[str, Any]], object]:
    return lambda data: data["daily"][name].pop()


def put(name: str, value: object) -> Callable[[dict[str, Any]], object]:
    return lambda data: data["daily"][name].__setitem__(5, value)


def shorten(data: dict[str, Any]) -> None:
    for column in data["daily"].values():
        column.pop()


def skip_day(data: dict[str, Any]) -> None:
    for column in data["daily"].values():
        del column[10]


@pytest.mark.parametrize(
    ("body", "reason"),
    [
        (b"<html>\xeb\xb9\x84\xeb\xb0\x80</html>", "형식이 다름"),
        (b"[]", "형식이 다름"),
        (partial(weather_body, lambda data: data.pop("daily_units")), "형식이 다름"),
        (partial(weather_body, lambda data: data["daily"].pop("snowfall_sum")), "형식이 다름"),
        (
            partial(weather_body, lambda data: data["daily"].update(snowfall_sum="비밀")),
            "형식이 다름",
        ),
        (
            partial(
                weather_body, lambda data: data["daily_units"].update(precipitation_sum="inch")
            ),
            "시간대나 단위",
        ),
        (partial(weather_body, lambda data: data.update(timezone="GMT")), "시간대나 단위"),
        (partial(weather_body, cut("precipitation_sum")), "날짜 수가 다름"),
        (partial(weather_body, shorten), "기간이 요청과 다름"),
        (partial(weather_body, skip_day), "빠지거나 순서가"),
        (partial(weather_body, put("time", "비밀")), "날짜를 해석할 수 없음"),
        (partial(weather_body, put("precipitation_sum", "비밀")), "범위를 벗어난"),
        (partial(weather_body, put("precipitation_sum", True)), "범위를 벗어난"),
        (partial(weather_body, put("precipitation_sum", -1)), "범위를 벗어난"),
        (partial(weather_body, put("precipitation_sum", None)), "최근이 아닌 날짜에 빈 값"),
        (b'{"daily": 1e99999999999999999999}', "형식이 다름"),
        (partial(weather_body, put("temperature_2m_max", float("nan"))), "범위를 벗어난"),
        (
            partial(
                weather_body,
                lambda data: data["daily"].update(snowfall_sum=[None] * len(data["daily"]["time"])),
            ),
            "최근이 아닌 날짜에 빈 값",
        ),
    ],
)
def test_bad_weather_changes_nothing(
    raw: Path,
    server: Server,
    capsys: pytest.CaptureFixture[str],
    body: bytes | Callable[[], bytes],
    reason: str,
) -> None:
    server.answer = weather_body()
    assert run("weather", raw) == 0
    before, rows = files(raw), query("SELECT * FROM raw.weather_daily")
    capsys.readouterr()
    server.answer = body if isinstance(body, bytes) else body()
    assert run("weather", raw) == 1
    error = capsys.readouterr().err
    assert reason in error
    assert not [secret for secret in SECRETS if secret in error]
    assert files(raw) == before
    assert query("SELECT * FROM raw.weather_daily") == rows


@pytest.mark.parametrize(
    ("body", "reason"),
    [
        (b"PK\x03\x04", "손상됨"),
        (rates_body(name="readme.txt"), "CSV가 0개"),
        (rates_body(""), "빈 파일"),
        (rates_body(",,\n,,\n"), "첫 줄이"),
        (rates_body(RATES.replace("KRW", "KRX")), "첫 줄이"),
        (rates_body(RATES.replace("JPY", "USD")), "첫 줄이"),
        (rates_body(RATES.replace("JPY", "비밀")), "첫 줄이"),
        (rates_body(RATES.replace("2026-12-17", "2026-12-18")), "3행 - 같은 날짜"),
        (rates_body(RATES.replace("2026-12-17", "17/12/2026")), "3행 - 날짜를"),
        (rates_body(RATES.replace("1.2,175", "비밀,175")), "3행 - 환율이 양수가"),
        (rates_body(RATES.replace("1.2,175", "0,175")), "3행 - 환율이 양수가"),
        (rates_body(RATES.replace("1.2,175", "-1.2,175")), "3행 - 환율이 양수가"),
        (rates_body(RATES.replace("1.2,175,1500,", "1.2,175,1500")), "3행 - 칸 수가"),
        (rates_body(RATES.replace("1.2,175,1500,", "1.2,175,1500,9")), "3행 - 이름 없는 열"),
        (rates_body("Date,KRW,\n2019-12-31,1300,\n"), "원화 환율이 없음"),
        # 옛 파일이 다시 오면 최근 환율이 사라진다.
        (
            rates_body(
                "\n".join(line for line in RATES.splitlines() if not line.startswith("2026-12"))
            ),
            "보관했던 환율 5개가 없음",
        ),
        (rates_body(RATES.replace("1.2,175", "N/A,175")), "보관했던 환율 1개가 없음"),
        (rates_body(RATES.replace("2026-12-18", "2999-12-18")), "오늘보다 뒤의 날짜"),
    ],
)
def test_bad_rates_change_nothing(
    raw: Path, server: Server, capsys: pytest.CaptureFixture[str], body: bytes, reason: str
) -> None:
    server.answer = rates_body()
    assert run("fx", raw) == 0
    before, rows = files(raw), query("SELECT * FROM raw.fx_rates_daily")
    capsys.readouterr()
    server.answer = body
    assert run("fx", raw) == 1
    error = capsys.readouterr().err
    assert reason in error
    assert "비밀" not in error
    assert files(raw) == before
    assert query("SELECT * FROM raw.fx_rates_daily") == rows


@pytest.mark.parametrize("source", ["weather", "fx"])
def test_damaged_snapshot_is_not_blamed_on_the_server(
    raw: Path, server: Server, capsys: pytest.CaptureFixture[str], source: str
) -> None:
    server.answer = {"weather": weather_body(), "fx": rates_body()}[source]
    assert run(source, raw) == 0
    [name] = files(raw)
    (raw / name).write_text("비밀", encoding="utf-8")
    assert run(source, raw) == 1
    error = capsys.readouterr().err
    assert "마지막 보관 파일이 손상됨" in error
    assert "비밀" not in error
    (raw / name).unlink()
    assert run(source, raw) == 0


URL = "https://example.invalid/?latitude=98.8"


@pytest.mark.parametrize(
    ("answer", "declared", "retry", "message"),
    [
        (TimeoutError(URL), None, True, "서버가 응답하지 않음"),
        (urllib.error.URLError(URL), None, True, "서버가 응답하지 않음"),
        (IncompleteRead(b"98.8"), None, True, "서버가 응답하지 않음"),
        (
            urllib.error.URLError(ssl.SSLCertVerificationError(URL)),
            None,
            False,
            "서버의 인증서를 확인할 수 없음",
        ),
        (b"short", "100", True, "응답이 중간에 끊김"),
        (b"x" * 11, None, False, "응답이 너무 큼"),
    ],
)
def test_transport_failures_are_classified_without_details(
    server: Server,
    monkeypatch: pytest.MonkeyPatch,
    answer: bytes | Exception,
    declared: str | None,
    retry: bool,
    message: str,
) -> None:
    monkeypatch.setattr(http, "MAX_BYTES", 10)
    server.answer, server.declared = answer, declared
    with pytest.raises(IngestError) as caught:
        http.get(URL, "시험")
    assert isinstance(caught.value, SourceUnavailableError) == retry
    assert str(caught.value) == f"시험: {message}"
    assert "98.8" not in str(caught.value)
    assert caught.value.__context__ is None or caught.value.__suppress_context__


class Handler(BaseHTTPRequestHandler):
    seen: list[tuple[str, str]] = []  # noqa: RUF012

    def do_GET(self) -> None:  # noqa: N802
        Handler.seen.append((self.path, self.headers["User-Agent"]))
        status = int(self.path.strip("/"))
        self.send_response(status)
        if status in (301, 302, 307):
            self.send_header("Location", "/200")
        self.send_header("Content-Length", "2")
        self.end_headers()
        self.wfile.write(b"ok")

    def log_message(self, format: str, *args: object) -> None:
        return


@pytest.fixture
def local(monkeypatch: pytest.MonkeyPatch) -> Iterator[str]:
    """이 컴퓨터 안의 서버. 실제 urllib이 상태 코드와 리디렉션을 어떻게 다루는지 본다."""
    Handler.seen.clear()
    monkeypatch.setattr(http, "_request", REAL_REQUEST)
    monkeypatch.setenv("no_proxy", "127.0.0.1")
    with HTTPServer(("127.0.0.1", 0), Handler) as running:
        thread = threading.Thread(target=running.serve_forever, daemon=True)
        thread.start()
        yield f"http://127.0.0.1:{running.server_port}"
        running.shutdown()
        thread.join()


@pytest.mark.parametrize(
    ("status", "retry"),
    [
        (301, False),
        (302, False),
        (307, False),
        (400, False),
        (404, False),
        (429, True),
        (503, True),
    ],
)
def test_real_client_follows_no_redirect(local: str, status: int, retry: bool) -> None:
    with pytest.raises(IngestError, match=f"^시험: HTTP {status}$") as caught:
        http.get(f"{local}/{status}", "시험")
    assert isinstance(caught.value, SourceUnavailableError) == retry
    assert [path for path, _ in Handler.seen] == [f"/{status}"]


def test_real_client_returns_the_body_with_a_plain_user_agent(local: str) -> None:
    assert http.get(f"{local}/200", "시험") == b"ok"
    [(_, agent)] = Handler.seen
    assert "lens" not in agent.lower()
    assert "@" not in agent


def test_certificates_are_verified(monkeypatch: pytest.MonkeyPatch) -> None:
    contexts: list[ssl.SSLContext] = []
    original = ssl.create_default_context

    def spy(**options: Any) -> ssl.SSLContext:
        contexts.append(original(**options))
        raise OSError

    monkeypatch.setattr(ssl, "create_default_context", spy)
    with pytest.raises(OSError):
        REAL_REQUEST("https://example.invalid")
    [context] = contexts
    assert context.verify_mode == ssl.CERT_REQUIRED
    assert context.check_hostname
    assert context.cert_store_stats()["x509_ca"] > 50


def test_parsed_types() -> None:
    days = weather.parse((API / "weather.json").read_bytes())
    assert len(days) == 28
    assert days[1][4] == Decimal("12.5")
    assert days[-1][1] is None
    assert len(fx.parse(rates_body())) == 14
