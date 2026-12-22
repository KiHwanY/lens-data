"""수동 실행 진입점: ``uv run python -m ingestion card``"""

import argparse
import sys
import traceback
from collections.abc import Sequence
from pathlib import Path

from dotenv import find_dotenv, load_dotenv

from ingestion.card import DEFAULT_MAPPING_DIR, DEFAULT_RAW_DIR, IngestResult, ingest_cards
from ingestion.errors import IngestError


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m ingestion")
    commands = parser.add_subparsers(dest="command", required=True)
    card = commands.add_parser("card", help="카드 CSV를 raw에 적재한다")
    card.add_argument("--raw-dir", type=Path, default=DEFAULT_RAW_DIR)
    card.add_argument("--mapping-dir", type=Path, default=DEFAULT_MAPPING_DIR)
    args = parser.parse_args(argv)

    try:
        # dbt와 같은 방식으로 읽어야 두 도구가 같은 DB를 쓴다.
        load_dotenv(find_dotenv(usecwd=True), override=False)
        _report(ingest_cards(args.raw_dir, args.mapping_dir))
    except IngestError as error:
        for message in error.messages:
            print(message, file=sys.stderr)
        print("수집 실패. 아무것도 적재하지 않았습니다.", file=sys.stderr)
        return 1
    except Exception as error:
        # 예외 메시지에는 값이 들어갈 수 있어 종류와 위치만 남긴다.
        print(f"예상하지 못한 오류: {type(error).__name__} ({_location(error)})", file=sys.stderr)
        return 1
    return 0


def _location(error: Exception) -> str:
    frames = [
        f"{frame.f_globals.get('__name__', '?')}:{line}"
        for frame, line in traceback.walk_tb(error.__traceback__)
    ]
    ours = [place for place in frames if place.startswith(("ingestion.", "__main__:"))]
    return ours[-1] if ours else "위치 모름"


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


if __name__ == "__main__":
    sys.exit(main())
