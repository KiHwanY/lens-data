"""수동 실행 진입점: ``uv run python -m reports``."""

import argparse
import sys
from collections.abc import Sequence
from datetime import date

from dotenv import find_dotenv, load_dotenv

from ingestion import warehouse
from ingestion.errors import IngestError, describe_unexpected
from reports import page
from reports.weekly import ReportError


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m reports", description="주간 리포트를 만든다")
    parser.add_argument("--week", help="다시 만들 주의 월요일 (예: 2026-12-14)")
    args = parser.parse_args(argv)
    try:
        load_dotenv(find_dotenv(usecwd=True), override=False)
        path = page.write_latest() if args.week is None else page.write_week(_monday(args.week))
    except IngestError as error:
        for message in error.messages:
            print(message, file=sys.stderr)
        print("리포트를 만들지 못했습니다. 지난 리포트는 그대로 있습니다.", file=sys.stderr)
        return 1
    except Exception as error:
        print(describe_unexpected(error), file=sys.stderr)
        return 1
    shown = (
        path.relative_to(warehouse.REPO_ROOT)
        if path.is_relative_to(warehouse.REPO_ROOT)
        else (path.name)
    )
    print(f"리포트를 만들었습니다: {shown}")
    return 0


def _monday(text: str) -> date:
    try:
        return date.fromisoformat(text)
    except ValueError:
        raise ReportError("날짜를 읽을 수 없음. 2026-12-14 형식으로 적어야 함") from None


if __name__ == "__main__":
    sys.exit(main())
