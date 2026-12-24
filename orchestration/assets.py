"""수집, dbt, 리포트를 감싼 asset.

Dagster는 예외 메시지와 메타데이터를 저장한다. 값이 들어갈 수 있는 예외는 그대로 올리지 않는다.
"""

import os
import shutil
import sys
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from dagster import (
    AssetExecutionContext,
    AssetKey,
    AssetSpec,
    Failure,
    MaterializeResult,
    RetryPolicy,
    asset,
    multi_asset,
)
from dagster_dbt import DbtCliResource, DbtProject, dbt_assets, get_asset_key_for_model

from ingestion import card, fx, http, reading, warehouse, weather, workout
from ingestion.errors import (
    DatabaseBusyError,
    IngestError,
    PartialIngestError,
    SourceUnavailableError,
    describe_unexpected,
)
from reports import page

TRANSACTIONS = AssetKey(["raw", "card_transactions"])
CATEGORY_RULES = AssetKey(["raw", "card_category_rules"])
WORKOUTS = AssetKey(["raw", "workout_sessions"])
BOOKS = AssetKey(["raw", "reading_books"])
WEATHER = AssetKey(["raw", "weather_daily"])
FX_RATES = AssetKey(["raw", "fx_rates_daily"])
WEEKLY_REPORT = AssetKey(["report", "weekly"])
REPORT_MARTS = (
    "fct_card_spending_daily",
    "fct_workout_daily",
    "fct_workout_weather_daily",
    "fct_reading_daily",
    "fct_api_freshness",
)
# 다시 실행하면 해결되는 실패만 재시도한다. 나머지는 _guarded가 재시도를 끈다.
RETRY = RetryPolicy(max_retries=3, delay=60)


@contextmanager
def _database_path() -> Iterator[None]:
    """dbt에 DB의 절대 경로를 넘긴다. dagster-dbt는 dbt를 transform/ 에서 실행한다."""
    before = os.environ.get(warehouse.DUCKDB_PATH_ENV)
    os.environ[warehouse.DUCKDB_PATH_ENV] = str(warehouse.warehouse_path())
    try:
        yield
    finally:
        if before is None:
            del os.environ[warehouse.DUCKDB_PATH_ENV]
        else:
            os.environ[warehouse.DUCKDB_PATH_ENV] = before


def _load_project() -> DbtProject:
    project = DbtProject(
        warehouse.REPO_ROOT / "transform",
        target_path=os.environ.get("DBT_TARGET_PATH", "target"),
        dbt_executable=Path(sys.executable).parent / "dbt",
    )
    with _database_path():
        # 모델이나 테스트를 고친 뒤의 옛 manifest를 쓰지 않도록 읽을 때마다 만든다.
        project.preparer.prepare(project)
    return project


DBT_PROJECT = _load_project()


@multi_asset(
    name="ingest_card",
    specs=[
        AssetSpec(TRANSACTIONS, description="카드사 공통 거래 표", group_name="raw"),
        AssetSpec(CATEGORY_RULES, description="개인 분류 규칙", group_name="raw"),
    ],
    retry_policy=RETRY,
)
def ingest_card() -> Iterator[MaterializeResult[None]]:
    result = _guarded(lambda: card.ingest_cards(card.DEFAULT_RAW_DIR, card.DEFAULT_MAPPING_DIR))
    yield MaterializeResult(
        asset_key=TRANSACTIONS,
        metadata={
            "files": len(result.files),
            "inserted_rows": result.inserted,
            "unconverted": result.unconverted,
            "missing_files": result.missing_files,
            "unknown_folders": result.unknown_folders,
            "suspicious_lines": sum(file.suspicious_lines for file in result.files),
        },
    )
    yield MaterializeResult(asset_key=CATEGORY_RULES, metadata={"rules": result.rules or 0})


@asset(
    key=WORKOUTS,
    description="Apple 건강에서 뽑은 운동",
    group_name="raw",
    retry_policy=RETRY,
)
def ingest_workout() -> MaterializeResult[None]:
    result = _guarded(
        lambda: workout.ingest_workouts(card.DEFAULT_RAW_DIR, workout.DEFAULT_INBOX_DIR)
    )
    return MaterializeResult(
        metadata={
            "rows": result.rows,
            "with_distance": result.with_distance,
            "saved": int(result.saved),
            "removed": result.removed,
            "inbox_files": result.inbox_files,
        }
    )


@asset(
    key=BOOKS,
    description="손으로 적는 독서 기록",
    group_name="raw",
    retry_policy=RETRY,
)
def ingest_reading() -> MaterializeResult[None]:
    result = _guarded(lambda: reading.ingest_reading(card.DEFAULT_RAW_DIR))
    return MaterializeResult(
        metadata={"rows": result.rows, "unread_columns": result.unread_columns}
    )


@asset(
    key=WEATHER,
    description="Open-Meteo의 하루 날씨",
    group_name="raw",
    retry_policy=RETRY,
)
def ingest_weather() -> MaterializeResult[None]:
    result = _guarded(lambda: weather.ingest_weather(card.DEFAULT_RAW_DIR))
    return MaterializeResult(metadata=_received(result.rows, result.saved))


@asset(
    key=FX_RATES,
    description="유럽중앙은행 기준환율",
    group_name="raw",
    retry_policy=RETRY,
)
def ingest_fx() -> MaterializeResult[None]:
    result = _guarded(lambda: fx.ingest_fx(card.DEFAULT_RAW_DIR))
    return MaterializeResult(metadata=_received(result.rows, result.saved))


def _received(rows: int, saved: bool) -> dict[str, int]:
    # 요청을 꺼 둔 채 잊으면 성공으로만 보이므로 함께 남긴다.
    return {"rows": rows, "saved": int(saved), "offline": int(http.is_offline())}


def _guarded[T](work: Callable[[], T]) -> T:
    """실행하고, 실패는 저장해도 되는 메시지만 담아 알린다."""
    try:
        return work()
    except (DatabaseBusyError, PartialIngestError, SourceUnavailableError) as error:
        raise Failure("\n".join(error.messages)) from None
    except IngestError as error:
        raise Failure("\n".join(error.messages), allow_retries=False) from None
    except Exception as error:
        raise Failure(describe_unexpected(error), allow_retries=False) from None


@dbt_assets(manifest=DBT_PROJECT.manifest_path, project=DBT_PROJECT, name="dbt_build")
def dbt_build(context: AssetExecutionContext, dbt: DbtCliResource) -> Iterator[Any]:
    with _database_path():
        # 수동 dbt 명령이 남긴 캐시에는 저장소 루트 기준의 시드 경로가 있어 여기서는 깨진다.
        invocation = dbt.cli(["build", "--no-partial-parse"], context=context, raise_on_error=False)
        yield from invocation.stream()
    if not invocation.is_successful():
        # 기본 예외에는 DuckDB 오류가 그대로 실려 값이 섞일 수 있다.
        raise Failure(
            "dbt build 실패. 실패한 check를 보거나 "
            f"transform/target/{invocation.target_path.name}/dbt.log 를 확인",
            allow_retries=False,
        )
    _remove_output(invocation.target_path)


def _remove_output(folder: Path) -> None:
    """성공한 실행의 산출물을 지운다. 실행마다 약 9MB씩 쌓인다. 실패한 것은 원인을 보게 둔다."""
    if folder.name.startswith("dbt_build-"):
        shutil.rmtree(folder, ignore_errors=True)


@asset(
    key=WEEKLY_REPORT,
    description="마지막으로 끝난 주의 리포트 (data/reports/latest.html)",
    group_name="report",
    deps=[get_asset_key_for_model([dbt_build], name) for name in REPORT_MARTS],
    retry_policy=RETRY,
)
def weekly_report() -> None:
    _guarded(page.write_latest)
