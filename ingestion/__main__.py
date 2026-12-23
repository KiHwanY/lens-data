"""수동 실행 진입점: ``uv run python -m ingestion card``. 나머지 명령은 ``--help`` 로 본다."""

import argparse
import sys
from collections.abc import Sequence
from pathlib import Path

from dotenv import find_dotenv, load_dotenv

from ingestion.card import DEFAULT_MAPPING_DIR, DEFAULT_RAW_DIR, IngestResult, ingest_cards
from ingestion.errors import IngestError, PartialIngestError, describe_unexpected
from ingestion.fx import FxResult, ingest_fx
from ingestion.http import OFFLINE_ENV, is_offline
from ingestion.reading import BOOKS_FILE, READING_FOLDER, ReadingResult, ingest_reading
from ingestion.unclassified import UnclassifiedMerchant, find_unclassified
from ingestion.weather import LOCATION_ENV, WeatherResult, ingest_weather
from ingestion.workout import DEFAULT_INBOX_DIR, WorkoutResult, ingest_workouts


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m ingestion")
    commands = parser.add_subparsers(dest="command", required=True)
    card = commands.add_parser("card", help="카드 CSV를 raw에 적재한다")
    card.add_argument("--raw-dir", type=Path, default=DEFAULT_RAW_DIR)
    card.add_argument("--mapping-dir", type=Path, default=DEFAULT_MAPPING_DIR)
    workout = commands.add_parser("workout", help="건강 앱의 내보내기에서 운동만 뽑아 적재한다")
    workout.add_argument("--raw-dir", type=Path, default=DEFAULT_RAW_DIR)
    workout.add_argument("--inbox-dir", type=Path, default=DEFAULT_INBOX_DIR)
    reading = commands.add_parser("reading", help="독서 기록 CSV를 적재한다")
    reading.add_argument("--raw-dir", type=Path, default=DEFAULT_RAW_DIR)
    weather = commands.add_parser("weather", help="날씨를 받아 적재한다 (반올림한 위치를 보낸다)")
    weather.add_argument("--raw-dir", type=Path, default=DEFAULT_RAW_DIR)
    fx = commands.add_parser("fx", help="환율을 받아 적재한다")
    fx.add_argument("--raw-dir", type=Path, default=DEFAULT_RAW_DIR)
    commands.add_parser(
        "unclassified", help="미분류 거래를 가맹점별로 보여준다 (가맹점명이 화면에 나온다)"
    )
    args = parser.parse_args(argv)

    try:
        # dbt와 같은 방식으로 읽어야 두 도구가 같은 DB를 쓴다.
        load_dotenv(find_dotenv(usecwd=True), override=False)
        if args.command == "card":
            _report(ingest_cards(args.raw_dir, args.mapping_dir))
        elif args.command == "workout":
            _report_workouts(ingest_workouts(args.raw_dir, args.inbox_dir))
        elif args.command == "reading":
            _report_reading(ingest_reading(args.raw_dir))
        elif args.command == "weather":
            _report_weather(ingest_weather(args.raw_dir))
        elif args.command == "fx":
            _report_fx(ingest_fx(args.raw_dir))
        else:
            _report_unclassified(find_unclassified())
    except IngestError as error:
        for message in error.messages:
            print(message, file=sys.stderr)
        if args.command != "unclassified" and not isinstance(error, PartialIngestError):
            print("수집 실패. 아무것도 적재하지 않았습니다.", file=sys.stderr)
        return 1
    except Exception as error:
        print(describe_unexpected(error), file=sys.stderr)
        return 1
    return 0


def _report(result: IngestResult) -> None:
    for file in result.files:
        note = " (앞의 파일과 내용이 같아 건너뜀)" if file.duplicate_content else ""
        print(
            f"{file.label}: 거래 {file.rows}건, 신규 {file.inserted}행, "
            f"건너뜀 {file.rows - file.inserted}행, 안내·합계 {file.skipped_lines}줄, "
            f"매핑에 없는 열 {file.unmapped_columns}개{note}"
        )
        if file.suspicious_lines:
            print(
                f"주의: {file.label}의 헤더 앞에 3칸 이상 채워진 줄이 {file.suspicious_lines}개 "
                "있습니다. 거래라면 빠진 것이니 파일을 확인하세요."
            )
    print(f"파일 {len(result.files)}개, 신규 {result.inserted}행")
    print(
        "개인 분류 규칙 파일 없음" if result.rules is None else f"개인 분류 규칙 {result.rules}개"
    )
    if result.unknown_folders:
        print(
            f"주의: 원본 폴더에 쓰지 않는 폴더가 {result.unknown_folders}개 있습니다. "
            "card, category_rules, workout, reading, weather, fx의 "
            "이름이 틀리지 않았는지 확인하세요."
        )
    if result.unconverted:
        print(
            f"주의: 원화 금액이 없는 해외 거래가 {result.unconverted}건 있습니다"
            "(파일 기준, 중복 포함). 지출 합계에서 빠지며 "
            "정확한 건수는 월별 지출의 unconverted_count에 있습니다."
        )
    if result.missing_files:
        print(
            f"주의: DB에는 있지만 원본 폴더에 없는 파일이 {result.missing_files}개 있습니다. "
            "DB를 새로 만들면 결과가 달라집니다."
        )


def _report_workouts(result: WorkoutResult) -> None:
    if result.saved:
        print(
            f"운동 {result.rows}건을 뽑았습니다. 거리가 있는 운동은 {result.with_distance}건입니다."
        )
        if result.repeated:
            print(f"파일 안에 똑같이 두 번 적힌 운동 {result.repeated}건은 하나만 남겼습니다.")
        if result.removed:
            print(f"주의: 지난번에 있던 운동 {result.removed}건이 새 내보내기에 없어 지웠습니다.")
        if result.export_date_missing:
            print("주의: 내보낸 날짜가 없어, 더 오래된 파일인지 확인하지 못했습니다.")
    else:
        print(f"새로 뽑을 내보내기 없음. 보관된 운동 {result.rows}건")
    if result.inbox_files:
        print("내보낸 zip을 지워도 됩니다. 건강 기록 전체가 들어 있으니 휴지통도 비우세요.")


def _report_reading(result: ReadingResult) -> None:
    if not result.file_found:
        print(f"{READING_FOLDER}/{BOOKS_FILE} 파일 없음. 독서 기록 0줄")
        return
    print(f"독서 기록 {result.rows}줄")
    if result.unread_columns:
        print(f"읽지 않는 열 {result.unread_columns}개")


def _report_weather(result: WeatherResult) -> None:
    if not result.location_set:
        print(f".env 에 {LOCATION_ENV} 이 없어 날씨를 받지 않았습니다.")
    _report_received(f"날씨 {result.rows}일", result.saved)


def _report_fx(result: FxResult) -> None:
    _report_received(f"환율 {result.rows}개", result.saved)


def _report_received(what: str, saved: bool) -> None:
    if is_offline():
        print(f"{OFFLINE_ENV} 이 켜져 있어 외부에 요청하지 않았습니다.")
    print(f"{what}. " + ("새로 받은 내용을 보관했습니다." if saved else "새로 보관한 응답 없음"))


def _report_unclassified(merchants: list[UnclassifiedMerchant]) -> None:
    if not merchants:
        print("미분류 거래 없음")
        return
    for item in merchants:
        note = f", 원화 금액 없음 {item.unconverted}건" if item.unconverted else ""
        print(
            f"{item.merchant_name} (업종: {item.industry or '없음'}): {item.count}건, "
            f"{item.spend_krw:,}원{note}, 마지막 거래 {item.last_date}"
        )


if __name__ == "__main__":
    sys.exit(main())
