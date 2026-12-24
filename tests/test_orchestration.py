"""Dagster 잡, 센서, 스케줄, 알림. daemon과 실제 알림 없이 가짜 데이터로만 확인한다."""

import importlib
import io
import json
import os
import shutil
import subprocess
import sys
import urllib.error
import zipfile
from collections.abc import Iterator
from datetime import date, datetime
from email.message import Message
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from zoneinfo import ZoneInfo

import pytest
from dagster import (
    AssetCheckSeverity,
    AssetKey,
    DagsterEventType,
    DagsterInstance,
    DefaultScheduleStatus,
    DefaultSensorStatus,
    Failure,
    RetryPolicy,
    RunRequest,
    SkipReason,
    build_run_status_sensor_context,
    build_schedule_context,
    build_sensor_context,
    in_process_executor,
)
from dagster._serdes import serialize_value
from dagster_dbt import DbtCliResource

from ingestion import card, warehouse, weather, workout
from ingestion.errors import DatabaseBusyError, IngestError, PartialIngestError

FIXTURES = warehouse.REPO_ROOT / "tests" / "fixtures"
SECRETS = ("비밀가게", "7777777")


@pytest.fixture(scope="module")
def lens(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Any]:
    """정의를 읽는다. 읽을 때 만드는 manifest가 사용자의 transform/target에 가지 않게 한다."""
    work = tmp_path_factory.mktemp("definitions")
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("DBT_TARGET_PATH", str(work / "target"))
        patch.setenv(warehouse.DUCKDB_PATH_ENV, str(work / "lens.duckdb"))
        patch.delenv("DAGSTER_IS_DEV_CLI", raising=False)
        modules = {
            name: importlib.import_module(f"orchestration.{name}")
            for name in ("assets", "automation", "alerts", "definitions")
        }
        assert (work / "target" / "manifest.json").is_file()
    yield SimpleNamespace(**modules)


@pytest.fixture
def raw(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """모든 경로를 임시 폴더로 돌린다. 원본 폴더에는 전체 픽스처가 있다."""
    folder = tmp_path / "raw"
    shutil.copytree(FIXTURES / "raw", folder)
    monkeypatch.setattr(card, "DEFAULT_RAW_DIR", folder)
    monkeypatch.setattr(card, "DEFAULT_MAPPING_DIR", FIXTURES / "card_mappings")
    monkeypatch.setenv(warehouse.DUCKDB_PATH_ENV, str(tmp_path / "db" / "lens.duckdb"))
    monkeypatch.setenv("DBT_TARGET_PATH", str(tmp_path / "target"))
    monkeypatch.setattr(workout, "DEFAULT_INBOX_DIR", tmp_path / "inbox")
    (tmp_path / "inbox").mkdir()
    return folder


def add_export(raw: Path, name: str = "export.zip") -> Path:
    path = raw.parent / "inbox" / name
    with zipfile.ZipFile(path, "w") as archive:
        archive.write(FIXTURES / "health" / "export.xml", "apple_health_export/export.xml")
    return path


@pytest.fixture
def instance() -> Iterator[DagsterInstance]:
    with DagsterInstance.ephemeral() as ephemeral:
        yield ephemeral


def refresh(lens: Any, instance: DagsterInstance, source: str = "card") -> Any:
    job = lens.definitions.defs.resolve_job_def(f"{source}_refresh")
    return job.execute_in_process(instance=instance, raise_on_error=False)


def stored(instance: DagsterInstance, run_id: str) -> str:
    """저장된 이벤트 전체. 이스케이프된 한글을 원래 글자로 바꾼다."""
    events = [json.loads(serialize_value(entry)) for entry in instance.all_logs(run_id)]
    return json.dumps(events, ensure_ascii=False)


def count(instance: DagsterInstance, run_id: str, kind: DagsterEventType) -> int:
    return len(instance.all_logs(run_id, of_type=kind))


def query(sql: str) -> list[tuple[object, ...]]:
    con = warehouse.connect(read_only=True)
    try:
        return con.execute(sql).fetchall()
    finally:
        con.close()


TOTALS = (
    "SELECT (SELECT count(*) FROM raw.card_transactions), count(*), sum(spend_krw) "
    "FROM marts.fct_card_spending_by_category_monthly"
)


def test_job_builds_everything_and_is_idempotent(
    lens: Any, raw: Path, instance: DagsterInstance
) -> None:
    first = refresh(lens, instance)
    assert first.success
    assert len(first.get_asset_materialization_events()) == 21
    checks = first.get_asset_check_evaluations()
    assert len(checks) == 141
    assert all(check.passed for check in checks)
    assert query(TOTALS) == [(32, 17, 550_900)]
    # 성공한 실행의 dbt 산출물은 남기지 않는다.
    assert not list((raw.parent / "target").glob("dbt_build-*"))
    text = stored(instance, first.run_id)
    # 저장된 글을 실제로 찾을 수 있는지 먼저 확인한다.
    assert "카드사 공통" in text or "fct_card_spending_monthly" in text
    assert not [value for value in ("가짜커피", "김가짜", "00000007", "550900") if value in text]

    loaded_at = "SELECT DISTINCT _loaded_at::VARCHAR FROM raw.card_transactions"
    before = query(loaded_at)
    second = refresh(lens, instance)
    assert second.success
    [transactions] = second.asset_materializations_for_node("ingest_card")[:1]
    assert transactions.asset_key == AssetKey(["raw", "card_transactions"])
    assert {name: item.value for name, item in transactions.metadata.items()} == {
        "files": 6,
        "inserted_rows": 0,
        "unconverted": 1,
        "missing_files": 0,
        "unknown_folders": 0,
        "suspicious_lines": 0,
    }
    assert query(TOTALS) == [(32, 17, 550_900)]
    assert query(loaded_at) == before


def test_unclassified_warning_does_not_fail_the_job(
    lens: Any, raw: Path, instance: DagsterInstance, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(card, "DEFAULT_RAW_DIR", FIXTURES / "sample")
    monkeypatch.setattr(card, "DEFAULT_MAPPING_DIR", warehouse.REPO_ROOT / "ingestion" / "cards")
    result = refresh(lens, instance)
    assert result.success
    [warning] = [check for check in result.get_asset_check_evaluations() if not check.passed]
    assert warning.check_name == "warn_unclassified_transactions"
    assert warning.severity == AssetCheckSeverity.WARN
    assert query(TOTALS) == [(85, 23, 3_239_400)]
    assert "FAKE BOOKS" not in stored(instance, result.run_id)


def test_failed_dbt_test_fails_the_job_without_values(
    lens: Any, raw: Path, instance: DagsterInstance, monkeypatch: pytest.MonkeyPatch
) -> None:
    original = card.ingest_cards

    def ingest_then_break(raw_dir: Path, mapping_dir: Path) -> card.IngestResult:
        result = original(raw_dir, mapping_dir)
        con = warehouse.connect()
        con.execute("UPDATE raw.card_category_rules SET category = '비밀가게'")
        con.close()
        return result

    monkeypatch.setattr(card, "ingest_cards", ingest_then_break)
    result = refresh(lens, instance)
    assert not result.success
    failed = [check for check in result.get_asset_check_evaluations() if not check.passed]
    assert {check.severity for check in failed} == {AssetCheckSeverity.ERROR}
    text = stored(instance, result.run_id)
    assert "dbt build 실패" in text
    assert not [secret for secret in SECRETS if secret in text]


def test_dbt_runtime_error_is_not_stored(
    lens: Any,
    raw: Path,
    tmp_path: Path,
    instance: DagsterInstance,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """변환 오류의 DuckDB 메시지에는 값이 그대로 들어 있다."""
    original = card.ingest_cards

    def ingest_then_break(raw_dir: Path, mapping_dir: Path) -> card.IngestResult:
        result = original(raw_dir, mapping_dir)
        con = warehouse.connect()
        con.execute("CREATE TABLE raw.kept AS SELECT * FROM raw.card_category_rules")
        con.execute("DROP TABLE raw.card_category_rules")
        con.execute(
            "CREATE VIEW raw.card_category_rules AS SELECT * REPLACE "
            "(CAST(CAST(category || '비밀가게 7777777' AS INTEGER) AS VARCHAR) AS category) "
            "FROM raw.kept"
        )
        con.close()
        return result

    monkeypatch.setattr(card, "ingest_cards", ingest_then_break)
    result = refresh(lens, instance)
    assert not result.success
    # 값이 든 오류가 실제로 났는지 dbt 로그로 먼저 확인한다. 한글은 이스케이프되어 있다.
    logs = [path.read_text(encoding="utf-8") for path in tmp_path.rglob("dbt.log")]
    assert any("Conversion Error" in log and "7777777" in log for log in logs)
    assert len(list((tmp_path / "target").glob("dbt_build-*/dbt.log"))) == 1
    text = stored(instance, result.run_id)
    assert "dbt build 실패" in text
    assert not [secret for secret in SECRETS if secret in text]


def test_job_works_after_a_manual_dbt_command(
    lens: Any, raw: Path, tmp_path: Path, instance: DagsterInstance
) -> None:
    """저장소 루트에서 실행한 dbt가 남긴 캐시의 시드 경로는 transform/ 에서 맞지 않는다."""
    subprocess.run(
        [
            str(Path(sys.executable).parent / "dbt"),
            "parse",
            *("--project-dir", "transform", "--profiles-dir", "transform"),
            *("--log-path", str(tmp_path / "manual")),
        ],
        cwd=warehouse.REPO_ROOT,
        env=dict(os.environ),
        check=True,
        capture_output=True,
        timeout=60,
    )
    assert (tmp_path / "target" / "partial_parse.msgpack").is_file()
    assert refresh(lens, instance).success


def test_dbt_gets_the_default_database_path(
    lens: Any,
    raw: Path,
    tmp_path: Path,
    instance: DagsterInstance,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    default = tmp_path / "default" / "lens.duckdb"
    monkeypatch.setattr(warehouse, "_DEFAULT_PATH", default)
    monkeypatch.delenv(warehouse.DUCKDB_PATH_ENV)
    seen: list[str | None] = []

    def stop(*_: object, **__: object) -> None:
        seen.append(os.environ.get(warehouse.DUCKDB_PATH_ENV))
        raise Failure("여기까지")

    monkeypatch.setattr(DbtCliResource, "cli", stop)
    assert not refresh(lens, instance).success
    assert seen == [str(default)]
    assert warehouse.DUCKDB_PATH_ENV not in os.environ


def test_bad_file_fails_once_and_skips_dbt(lens: Any, raw: Path, instance: DagsterInstance) -> None:
    (raw / "card/fake_a/2026-03.csv").write_text("비밀가게,7777777\n", encoding="utf-8")
    result = refresh(lens, instance)
    assert not result.success
    assert count(instance, result.run_id, DagsterEventType.ASSET_MATERIALIZATION) == 0
    assert count(instance, result.run_id, DagsterEventType.STEP_UP_FOR_RETRY) == 0
    text = stored(instance, result.run_id)
    assert "fake_a/2026-03.csv: 필요한 컬럼을 찾지 못함" in text
    assert not [secret for secret in SECRETS if secret in text]


@pytest.mark.parametrize(
    ("error", "retries", "expected"),
    [
        (DatabaseBusyError("DB를 열 수 없음"), 3, "DB를 열 수 없음"),
        (PartialIngestError("규칙은 반영하지 못함"), 3, "규칙은 반영하지 못함"),
        (IngestError(["첫째 오류", "둘째 오류"]), 0, "둘째 오류"),
        (RuntimeError("비밀가게 7777777"), 0, "예상하지 못한 오류: RuntimeError"),
    ],
)
def test_only_recoverable_failures_are_retried(
    lens: Any,
    raw: Path,
    instance: DagsterInstance,
    monkeypatch: pytest.MonkeyPatch,
    error: Exception,
    retries: int,
    expected: str,
) -> None:
    def fail(*_: object) -> None:
        try:
            raise ValueError("비밀가게 7777777")
        except ValueError:
            raise error  # noqa: B904  원인 예외가 저장되지 않는지 확인한다

    for source in ("card", "workout", "reading", "weather", "fx"):
        ingest = getattr(lens.assets, f"ingest_{source}")
        assert ingest.op.retry_policy == RetryPolicy(max_retries=3, delay=60)
    monkeypatch.setattr(RetryPolicy, "calculate_delay", lambda *_: 0)
    monkeypatch.setattr(card, "ingest_cards", fail)
    result = refresh(lens, instance)
    assert not result.success
    assert count(instance, result.run_id, DagsterEventType.STEP_UP_FOR_RETRY) == retries
    assert count(instance, result.run_id, DagsterEventType.ASSET_MATERIALIZATION) == 0
    text = stored(instance, result.run_id)
    assert expected in text
    assert not [secret for secret in SECRETS if secret in text]


def test_locked_database_is_recoverable(
    lens: Any, raw: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse() -> None:
        raise OSError("lock")

    monkeypatch.setattr(warehouse, "connect", refuse)
    with pytest.raises(Failure) as caught:
        lens.assets._guarded(lambda: card.ingest_cards(raw, FIXTURES / "card_mappings"))
    assert caught.value.allow_retries is not False


def evaluate(lens: Any, cursor: str | None) -> tuple[object, str | None]:
    context = build_sensor_context(cursor=cursor)
    result = lens.automation.card_files_changed(context)
    return result, context.cursor


def test_sensor_runs_once_after_files_settle(lens: Any, raw: Path) -> None:
    result, cursor = evaluate(lens, None)
    assert isinstance(result, SkipReason)
    assert "복사가 끝나기를" in str(result.skip_message)
    result, cursor = evaluate(lens, cursor)
    assert isinstance(result, RunRequest)
    assert result.run_key is None
    for _ in range(3):
        result, cursor = evaluate(lens, cursor)
        assert isinstance(result, SkipReason)
        assert result.skip_message == "변경 없음"
    assert cursor is not None
    assert "fake_a" not in cursor

    # 복사 중이라 볼 때마다 크기가 다르면 실행하지 않는다.
    growing = raw / "card/fake_a/2026-04.csv"
    for size in (1, 2, 3):
        growing.write_text("x" * size, encoding="utf-8")
        result, cursor = evaluate(lens, cursor)
        assert isinstance(result, SkipReason)
    assert isinstance(evaluate(lens, cursor)[0], RunRequest)


@pytest.mark.parametrize("change", ["edit", "delete", "rename", "add_rule_back"])
def test_sensor_notices_every_kind_of_change(lens: Any, raw: Path, change: str) -> None:
    rules = raw / "category_rules/card.csv"
    original = rules.read_bytes()
    if change == "add_rule_back":
        rules.unlink()
    _, cursor = evaluate(lens, None)
    _, cursor = evaluate(lens, cursor)
    target = raw / "card/fake_a/2026-01.csv"
    if change == "edit":
        rules.write_bytes(original + b"\n")
    elif change == "delete":
        target.unlink()
    elif change == "rename":
        target.rename(target.with_name("2026-01_2.csv"))
    else:
        rules.write_bytes(original)
    result, cursor = evaluate(lens, cursor)
    assert isinstance(result, SkipReason)
    assert isinstance(evaluate(lens, cursor)[0], RunRequest)


@pytest.mark.parametrize("change", ["same_size", "same_mtime"])
def test_sensor_looks_at_both_size_and_time(lens: Any, raw: Path, change: str) -> None:
    target = raw / "card/fake_a/2026-01.csv"
    before = target.stat()
    _, cursor = evaluate(lens, None)
    _, cursor = evaluate(lens, cursor)
    if change == "same_size":
        os.utime(target, ns=(before.st_atime_ns, before.st_mtime_ns + 1))
    else:
        target.write_bytes(target.read_bytes() + b"\n")
        os.utime(target, ns=(before.st_atime_ns, before.st_mtime_ns))
    _, cursor = evaluate(lens, cursor)
    assert isinstance(evaluate(lens, cursor)[0], RunRequest)


@pytest.mark.parametrize("problem", ["stray_file", "empty_folder", "missing_mapping"])
def test_fixing_what_ingestion_rejects_runs_again(
    lens: Any, raw: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, problem: str
) -> None:
    mappings = tmp_path / "mappings"
    shutil.copytree(FIXTURES / "card_mappings", mappings)
    monkeypatch.setattr(card, "DEFAULT_MAPPING_DIR", mappings)
    mapping = mappings / "fake_a.toml"
    content = mapping.read_bytes()
    if problem == "stray_file":
        (raw / "stray.csv").touch()
    elif problem == "empty_folder":
        (raw / "card/unknown").mkdir()
    else:
        mapping.unlink()
    with pytest.raises(IngestError):
        card.ingest_cards(raw, mappings)
    _, cursor = evaluate(lens, None)
    result, cursor = evaluate(lens, cursor)
    assert isinstance(result, RunRequest)

    if problem == "stray_file":
        (raw / "stray.csv").unlink()
    elif problem == "empty_folder":
        (raw / "card/unknown").rmdir()
    else:
        mapping.write_bytes(content)
    card.ingest_cards(raw, mappings)
    _, cursor = evaluate(lens, cursor)
    assert isinstance(evaluate(lens, cursor)[0], RunRequest)


def test_sensor_follows_links_like_ingestion(lens: Any, raw: Path, tmp_path: Path) -> None:
    folder = raw / "card/fake_a"
    folder.rename(tmp_path / "elsewhere")
    for other in (raw / "card").iterdir():
        shutil.rmtree(other)
    folder.symlink_to(tmp_path / "elsewhere", target_is_directory=True)
    _, cursor = evaluate(lens, None)
    result, cursor = evaluate(lens, cursor)
    assert isinstance(result, RunRequest)
    (tmp_path / "elsewhere" / "2026-01.csv").write_text("고침", encoding="utf-8")
    _, cursor = evaluate(lens, cursor)
    assert isinstance(evaluate(lens, cursor)[0], RunRequest)


def test_broken_link_is_reported_by_ingestion(lens: Any, raw: Path, tmp_path: Path) -> None:
    """센서가 "다음에 다시 확인"에 머물면 아무도 알 수 없다."""
    (raw / "card/fake_a/2026-09.csv").symlink_to(tmp_path / "gone.csv")
    _, cursor = evaluate(lens, None)
    assert isinstance(evaluate(lens, cursor)[0], RunRequest)


def test_old_manifest_is_replaced(
    lens: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manifest = tmp_path / "target" / "manifest.json"
    manifest.parent.mkdir()
    manifest.write_text("{}", encoding="utf-8")
    monkeypatch.setenv("DBT_TARGET_PATH", str(manifest.parent))
    lens.assets._load_project()
    assert json.loads(manifest.read_text(encoding="utf-8"))["nodes"]


def test_unreadable_folder_is_not_ignored(lens: Any, raw: Path) -> None:
    folder = raw / "card/fake_a"
    folder.chmod(0)
    try:
        result, cursor = evaluate(lens, None)
    finally:
        folder.chmod(0o755)
    assert isinstance(result, SkipReason)
    assert result.skip_message == lens.automation.UNREADABLE
    assert not cursor


def test_sensor_and_schedule_wait_for_card_files(
    lens: Any, raw: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    shutil.rmtree(raw / "card")
    (raw / "card").mkdir()
    (raw / "card" / ".DS_Store").touch()
    monday = datetime(2026, 12, 28, 8, 0, tzinfo=ZoneInfo("Asia/Seoul"))
    results = [
        evaluate(lens, None)[0],
        lens.automation.weekly_card_refresh(
            build_schedule_context(scheduled_execution_time=monday)
        ),
    ]
    for result in results:
        assert isinstance(result, SkipReason)
        assert result.skip_message == "카드 파일 없음"


def test_vanishing_file_is_checked_again_without_its_name(
    lens: Any, raw: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def vanish(*_: Path) -> None:
        raise FileNotFoundError(2, "No such file", "비밀가게.csv")

    monkeypatch.setattr(lens.automation, "card_fingerprint", vanish)
    result, cursor = evaluate(lens, "{}")
    assert isinstance(result, SkipReason)
    assert "다음에 다시 확인" in str(result.skip_message)
    assert "비밀가게" not in str(result.skip_message)
    assert cursor == "{}"
    # 스케줄은 실행해서 수집이 이유를 알리게 한다.
    assert isinstance(lens.automation.weekly_card_refresh(build_schedule_context()), RunRequest)


def test_schedule_is_monday_morning_in_korea(lens: Any, raw: Path) -> None:
    schedule = lens.automation.weekly_card_refresh
    assert schedule.cron_schedule == "0 8 * * 1"
    assert schedule.execution_timezone == "Asia/Seoul"
    assert schedule.default_status == DefaultScheduleStatus.RUNNING
    assert isinstance(schedule(build_schedule_context()), RunRequest)
    for sensor in (lens.automation.card_files_changed, lens.alerts.notify_on_failure):
        assert sensor.default_status == DefaultSensorStatus.RUNNING
    assert lens.automation.card_files_changed.minimum_interval_seconds == 60


@pytest.mark.parametrize(
    "error",
    [
        None,
        FileNotFoundError("osascript"),
        subprocess.TimeoutExpired("osascript", 10),
        subprocess.CalledProcessError(1, "osascript"),
    ],
)
def test_notification_is_fixed_text_and_never_raises(
    lens: Any, monkeypatch: pytest.MonkeyPatch, error: Exception | None
) -> None:
    calls: list[tuple[object, dict[str, object]]] = []

    def run(command: object, **options: object) -> None:
        calls.append((command, options))
        if error:
            raise error

    monkeypatch.setattr(subprocess, "run", run)
    assert lens.alerts.show_notification("card_refresh") == (
        type(error).__name__ if error else None
    )
    [(command, options)] = calls
    assert command == (
        "/usr/bin/osascript",
        "-e",
        'display notification "카드 데이터 갱신에 실패했습니다. Dagster에서 원인을 확인하세요." '
        'with title "Lens"',
    )
    assert options["timeout"] == 10
    assert "shell" not in options


@pytest.mark.parametrize(
    ("source", "word"),
    [
        ("card", "카드"),
        ("workout", "운동"),
        ("reading", "독서"),
        ("weather", "날씨"),
        ("fx", "환율"),
    ],
)
def test_failed_run_notifies(
    lens: Any,
    raw: Path,
    instance: DagsterInstance,
    monkeypatch: pytest.MonkeyPatch,
    source: str,
    word: str,
) -> None:
    (raw / "card/fake_a/2026-03.csv").write_text("비밀가게\n", encoding="utf-8")
    (raw / "reading/비밀제목.csv").touch()
    (raw.parent / "inbox" / "김가짜.zip").write_text("7777777", encoding="utf-8")
    for folder in ("weather/open_meteo", "fx/ecb"):
        (raw / folder).mkdir(parents=True)
        (raw / folder / "20261219T000000Z.zip").write_text("7777777", encoding="utf-8")
    result = refresh(lens, instance, source)
    assert not result.success
    calls: list[tuple[str, ...]] = []
    monkeypatch.setattr(subprocess, "run", lambda command, **_: calls.append(command))
    lens.alerts.notify_on_failure(
        build_run_status_sensor_context(
            sensor_name="notify_on_failure",
            dagster_instance=instance,
            dagster_run=result.dagster_run,
            dagster_event=result.get_run_failure_event(),
        ).for_run_failure()
    )
    [(_, _, script)] = calls
    assert script == (
        f'display notification "{word} 데이터 갱신에 실패했습니다. '
        'Dagster에서 원인을 확인하세요." with title "Lens"'
    )
    text = stored(instance, result.run_id)
    assert not [value for value in (*SECRETS, "비밀제목", "김가짜") if value in text]


def test_every_job_is_watched_and_runs_in_one_process(lens: Any) -> None:
    repository = lens.definitions.defs.get_repository_def()
    jobs = {f"{source}_refresh" for source in ("card", "workout", "reading", "weather", "fx")}
    # 대상 잡을 지정하지 않으면 다른 잡의 실패에도 알린다.
    assert {job.name for job in lens.alerts.notify_on_failure._monitored_jobs} == jobs
    assert set(lens.alerts._SCRIPTS) == jobs
    for name in jobs:
        assert repository.get_job(name).executor_def is in_process_executor


def test_other_sources_run_when_one_is_broken(
    lens: Any, raw: Path, instance: DagsterInstance
) -> None:
    export = add_export(raw)
    good = refresh(lens, instance, "workout")
    assert good.success
    assert len(good.get_asset_materialization_events()) == 20
    assert len(good.get_asset_check_evaluations()) == 141
    [event] = good.asset_materializations_for_node("raw__workout_sessions")
    assert {name: item.value for name, item in event.metadata.items()} == {
        "rows": 6,
        "with_distance": 5,
        "saved": 1,
        "removed": 0,
        "inbox_files": 1,
    }
    totals = "SELECT sum(duration_seconds), sum(distance_m) FROM marts.fct_workout_daily"
    assert query(totals) == [(16_050, 40_825)]

    export.write_text("깨진 파일", encoding="utf-8")
    broken = refresh(lens, instance, "workout")
    assert not broken.success
    assert count(instance, broken.run_id, DagsterEventType.STEP_UP_FOR_RETRY) == 0
    assert count(instance, broken.run_id, DagsterEventType.ASSET_MATERIALIZATION) == 0
    assert refresh(lens, instance, "card").success
    assert query(totals) == [(16_050, 40_825)]
    text = stored(instance, good.run_id) + stored(instance, broken.run_id)
    assert "zip 파일이 아니거나 손상됨" in text
    for value in ("1900-01-02", "가짜혈액형", "7777777", "김가짜", "Apple Watch", "가짜러닝앱"):
        assert value not in text


def add_responses(raw: Path) -> None:
    (raw / "weather/open_meteo").mkdir(parents=True)
    (raw / "fx/ecb").mkdir(parents=True)
    shutil.copy(FIXTURES / "api/weather.json", raw / "weather/open_meteo" / "20261219T000000Z.json")
    with zipfile.ZipFile(raw / "fx/ecb/20261219T000000Z.zip", "w") as archive:
        archive.write(FIXTURES / "api/eurofxref-hist.csv", "eurofxref-hist.csv")


ESTIMATED = "SELECT sum(spend_krw), sum(estimated_krw) FROM marts.fct_card_spending_monthly"


def test_api_jobs_do_not_block_the_card_job(
    lens: Any, raw: Path, instance: DagsterInstance, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("LENS_OFFLINE", "1")
    add_responses(raw)
    assert refresh(lens, instance).success
    result = refresh(lens, instance, "fx")
    assert result.success
    assert len(result.get_asset_materialization_events()) == 20
    assert len(result.get_asset_check_evaluations()) == 141
    [event] = result.asset_materializations_for_node("raw__fx_rates_daily")
    assert {name: item.value for name, item in event.metadata.items()} == {
        "rows": 14,
        "saved": 0,
        "offline": 1,
    }
    assert query(ESTIMATED) == [(550_900, 100_000)]

    (raw / "fx/ecb/20261220T000000Z.zip").write_text("깨짐", encoding="utf-8")
    broken = refresh(lens, instance, "fx")
    assert not broken.success
    assert count(instance, broken.run_id, DagsterEventType.STEP_UP_FOR_RETRY) == 0
    assert refresh(lens, instance).success
    assert query(ESTIMATED) == [(550_900, 100_000)]


def unavailable(url: str) -> tuple[int, str | None, bytes]:
    raise TimeoutError(url)


def server_error(url: str) -> tuple[int, str | None, bytes]:
    raise urllib.error.HTTPError(url, 503, url, Message(), io.BytesIO(url.encode()))


def bad_request(url: str) -> tuple[int, str | None, bytes]:
    raise urllib.error.HTTPError(url, 400, url, Message(), io.BytesIO(url.encode()))


@pytest.mark.parametrize(
    ("request_", "message", "retried"),
    [
        (unavailable, "날씨: 서버가 응답하지 않음", True),
        (server_error, "날씨: HTTP 503", True),
        (bad_request, "날씨: HTTP 400", False),
    ],
)
def test_failed_weather_request_hides_location_and_retries_only_when_useful(
    lens: Any,
    raw: Path,
    instance: DagsterInstance,
    monkeypatch: pytest.MonkeyPatch,
    capfd: pytest.CaptureFixture[str],
    request_: object,
    message: str,
    retried: bool,
) -> None:
    monkeypatch.setenv("LENS_WEATHER_LOCATION", "12.3456,98.7654")
    monkeypatch.setattr("ingestion.http._request", request_)
    # 1분씩 기다리지 않도록 정책은 그대로 두고 재시도할 실패인지만 본다.
    with pytest.raises(Failure) as caught:
        lens.assets._guarded(lambda: weather.ingest_weather(raw))
    assert (caught.value.allow_retries is not False) == retried
    monkeypatch.setattr("orchestration.assets.SourceUnavailableError", ZeroDivisionError)
    result = refresh(lens, instance, "weather")
    assert not result.success
    output = capfd.readouterr()
    text = stored(instance, result.run_id) + output.out + output.err
    assert message in text
    for secret in ("12.3456", "98.7654", "98.8", "latitude", "open-meteo.com"):
        assert secret not in text
    assert not (raw / "weather").exists()


def test_reading_job_keeps_titles_out_of_dagster(
    lens: Any, raw: Path, instance: DagsterInstance
) -> None:
    result = refresh(lens, instance, "reading")
    assert result.success
    assert query(
        "SELECT sum(books_finished), sum(pages_finished) FROM marts.fct_reading_daily"
    ) == [(3, 640)]
    text = stored(instance, result.run_id)
    assert "fct_reading_daily" in text
    assert "가짜 소설" not in text


def sense(lens: Any, name: str, cursor: str | None) -> tuple[object, str | None]:
    context = build_sensor_context(cursor=cursor)
    result = getattr(lens.automation, name)(context)
    return result, context.cursor


def test_export_sensor_ignores_an_emptied_inbox(lens: Any, raw: Path) -> None:
    name = "health_export_added"
    result, cursor = sense(lens, name, None)
    assert isinstance(result, SkipReason)
    assert result.skip_message == "건강 데이터 내보내기 없음"
    first = add_export(raw)
    _, cursor = sense(lens, name, cursor)
    result, cursor = sense(lens, name, cursor)
    assert isinstance(result, RunRequest)
    # 둘 이상이면 수집이 실패한다. 하나를 지웠을 때 다시 실행돼야 한다.
    second = add_export(raw, "second.zip")
    _, cursor = sense(lens, name, cursor)
    result, cursor = sense(lens, name, cursor)
    assert isinstance(result, RunRequest)
    second.unlink()
    _, cursor = sense(lens, name, cursor)
    result, cursor = sense(lens, name, cursor)
    assert isinstance(result, RunRequest)
    first.unlink()
    for _ in range(3):
        result, cursor = sense(lens, name, cursor)
        assert isinstance(result, SkipReason)


def test_reading_sensor_runs_once_after_the_file_is_deleted(lens: Any, raw: Path) -> None:
    name = "reading_files_changed"
    books = raw / "reading/books.csv"
    content = books.read_bytes()
    books.unlink()
    for _ in range(3):
        result, cursor = sense(lens, name, None)
        assert isinstance(result, SkipReason)
        assert result.skip_message == "독서 기록 없음"
    books.write_bytes(content)
    _, cursor = sense(lens, name, cursor)
    result, cursor = sense(lens, name, cursor)
    assert isinstance(result, RunRequest)
    books.unlink()
    _, cursor = sense(lens, name, cursor)
    result, cursor = sense(lens, name, cursor)
    assert isinstance(result, RunRequest)
    result, cursor = sense(lens, name, cursor)
    assert isinstance(result, SkipReason)


def test_new_schedules_skip_only_without_input(
    lens: Any, raw: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def weekly(source: str) -> object:
        schedule = getattr(lens.automation, f"weekly_{source}_refresh")
        assert schedule.cron_schedule == "0 8 * * 1"
        assert schedule.execution_timezone == "Asia/Seoul"
        return schedule(build_schedule_context())

    assert isinstance(weekly("workout"), SkipReason)
    export = add_export(raw)
    assert isinstance(weekly("workout"), RunRequest)
    workout.ingest_workouts(raw, raw.parent / "inbox")
    export.unlink()
    assert isinstance(weekly("workout"), RunRequest)

    assert isinstance(weekly("fx"), RunRequest)
    skipped = weekly("weather")
    assert isinstance(skipped, SkipReason)
    assert skipped.skip_message == "날씨를 받을 위치가 설정되지 않음"
    monkeypatch.setenv("LENS_WEATHER_LOCATION", "12.3456,98.7654")
    assert isinstance(weekly("weather"), RunRequest)
    monkeypatch.delenv("LENS_WEATHER_LOCATION")
    add_responses(raw)
    assert isinstance(weekly("weather"), RunRequest)

    assert isinstance(weekly("reading"), RunRequest)
    (raw / "reading/books.csv").unlink()
    assert isinstance(weekly("reading"), SkipReason)


def test_instance_settings_are_private_and_serial(tmp_path: Path) -> None:
    shutil.copyfile(warehouse.REPO_ROOT / "dagster.yaml", tmp_path / "dagster.yaml")
    with DagsterInstance.from_config(str(tmp_path)) as configured:
        assert not configured.telemetry_enabled
        assert type(configured.compute_log_manager).__name__ == "NoOpComputeLogManager"
        assert configured.get_concurrency_config().run_queue_config is not None
        assert configured.get_settings("concurrency") == {"runs": {"max_concurrent_runs": 1}}
        assert configured.run_monitoring_enabled
        assert configured.run_monitoring_max_runtime_seconds == 1800


def test_definitions_do_not_leak_the_database_path(lens: Any) -> None:
    before = os.environ.get(warehouse.DUCKDB_PATH_ENV)
    with lens.assets._database_path():
        assert Path(os.environ[warehouse.DUCKDB_PATH_ENV]).is_absolute()
    assert os.environ.get(warehouse.DUCKDB_PATH_ENV) == before


def test_report_follows_the_marts(lens: Any) -> None:
    definition = lens.assets.weekly_report
    assert definition.op.retry_policy == RetryPolicy(max_retries=3, delay=60)
    assert definition.asset_deps[AssetKey(["report", "weekly"])] == {
        AssetKey(["marts", name]) for name in lens.assets.REPORT_MARTS
    }


def test_failed_source_keeps_the_report_and_other_jobs_refresh_it(
    lens: Any, raw: Path, instance: DagsterInstance, report_folder: Path
) -> None:
    result = refresh(lens, instance)
    assert result.success
    [event] = result.asset_materializations_for_node("report__weekly")
    assert not event.metadata
    latest = report_folder / "latest.html"
    made = latest.read_bytes()
    assert "주간 리포트".encode() in made

    (raw / "card/fake_a/2026-03.csv").write_text("비밀가게\n", encoding="utf-8")
    latest.write_text("지난 리포트", encoding="utf-8")
    assert not refresh(lens, instance).success
    assert latest.read_text(encoding="utf-8") == "지난 리포트"
    assert refresh(lens, instance, "reading").success
    assert "독서 기록이 없습니다" not in latest.read_text(encoding="utf-8")
    assert [path.name for path in report_folder.iterdir()] == ["latest.html"]


def test_amounts_in_the_report_are_not_stored(
    lens: Any,
    raw: Path,
    instance: DagsterInstance,
    monkeypatch: pytest.MonkeyPatch,
    capfd: pytest.CaptureFixture[str],
    report_folder: Path,
) -> None:
    monkeypatch.setattr("reports.weekly.last_finished_monday", lambda: date(2026, 2, 9))
    result = refresh(lens, instance)
    assert result.success
    output = capfd.readouterr()
    text = stored(instance, result.run_id) + output.out + output.err
    html = (report_folder / "latest.html").read_text(encoding="utf-8")
    for amount in ("95,400", "84,625", "325,000"):
        assert amount in html
        assert amount not in text
        assert amount.replace(",", "") not in text


def test_failed_dbt_keeps_the_report(
    lens: Any,
    raw: Path,
    instance: DagsterInstance,
    monkeypatch: pytest.MonkeyPatch,
    report_folder: Path,
) -> None:
    report_folder.mkdir()
    latest = report_folder / "latest.html"
    latest.write_text("지난 리포트", encoding="utf-8")

    def stop(*_: object, **__: object) -> None:
        raise Failure("dbt 실패", allow_retries=False)

    monkeypatch.setattr(DbtCliResource, "cli", stop)
    assert not refresh(lens, instance).success
    assert latest.read_text(encoding="utf-8") == "지난 리포트"


@pytest.mark.parametrize(
    ("error", "retries", "expected"),
    [
        (DatabaseBusyError("DB를 열 수 없음"), 3, "DB를 열 수 없음"),
        (RuntimeError("비밀가게 7777777"), 0, "예상하지 못한 오류: RuntimeError"),
    ],
)
def test_failed_report_is_retried_only_when_useful(
    lens: Any,
    raw: Path,
    instance: DagsterInstance,
    monkeypatch: pytest.MonkeyPatch,
    error: Exception,
    retries: int,
    expected: str,
) -> None:
    def fail() -> None:
        raise error

    monkeypatch.setattr(RetryPolicy, "calculate_delay", lambda *_: 0)
    monkeypatch.setattr("reports.page.write_latest", fail)
    result = refresh(lens, instance)
    assert not result.success
    assert count(instance, result.run_id, DagsterEventType.STEP_UP_FOR_RETRY) == retries
    # 데이터는 이미 갱신됐다.
    assert count(instance, result.run_id, DagsterEventType.ASSET_MATERIALIZATION) == 20
    text = stored(instance, result.run_id)
    assert expected in text
    assert not [secret for secret in SECRETS if secret in text]


def test_only_dbt_output_folders_are_removed(lens: Any, tmp_path: Path) -> None:
    for name in ("dbt_build-1234567-abcdefg", "target"):
        (tmp_path / name).mkdir()
        (tmp_path / name / "dbt.log").touch()
        lens.assets._remove_output(tmp_path / name)
    lens.assets._remove_output(tmp_path / "dbt_build-gone")
    assert [path.name for path in tmp_path.iterdir()] == ["target"]
