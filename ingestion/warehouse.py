"""DuckDB 웨어하우스 연결과 멱등 적재.

오류 메시지에는 행의 값을 싣지 않는다. 개인 데이터가 로그에 남을 수 있기 때문이다.
"""

import os
from collections import Counter
from collections.abc import Sequence
from contextlib import suppress
from datetime import datetime
from itertools import batched
from pathlib import Path

import duckdb
import polars as pl

DUCKDB_PATH_ENV = "LENS_DUCKDB_PATH"
TIMEZONE = "Asia/Seoul"

REPO_ROOT = Path(__file__).resolve().parent.parent
_DEFAULT_PATH = REPO_ROOT / "data" / "warehouse" / "lens.duckdb"
_INCOMING_VIEW = "_lens_incoming"
_INSERT_ROWS = 500


class LoadError(RuntimeError):
    """적재 실패. 메시지에 행의 값을 담지 않는다."""


def warehouse_path() -> Path:
    """환경변수가 있으면 그 절대 경로, 없으면 저장소의 기본 경로를 돌려준다."""
    configured = os.environ.get(DUCKDB_PATH_ENV)
    if configured is None:
        return _DEFAULT_PATH
    path = Path(configured)
    if not path.is_absolute():
        raise ValueError(f"{DUCKDB_PATH_ENV} 는 절대 경로여야 한다. 쓰지 않으려면 설정을 지운다.")
    return path


def connect(path: Path | None = None, *, read_only: bool = False) -> duckdb.DuckDBPyConnection:
    """세션 시간대를 KST로 고정한 연결을 연다."""
    target = warehouse_path() if path is None else path
    if not read_only:
        target.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(target), read_only=read_only)
    con.execute(f"SET TimeZone = '{TIMEZONE}'")
    return con


def load_idempotent(
    con: duckdb.DuckDBPyConnection,
    frame: pl.DataFrame,
    *,
    schema: str,
    table: str,
    key: Sequence[str],
) -> int:
    """키가 아직 없는 행만 한 트랜잭션으로 넣고, 새로 들어간 행 수를 돌려준다.

    대상 테이블에는 ``key`` 와 같은 PRIMARY KEY 또는 UNIQUE 제약이 있어야 한다.
    제약이 없으면 중복을 막을 수 없으므로 DuckDB가 오류를 낸다.
    컬럼 타입은 호출하는 쪽이 미리 검증한다. DuckDB는 실수를 정수 컬럼에 반올림해 넣는다.
    """
    # UNIQUE 제약은 NULL을 서로 다른 값으로 보므로 NULL 키는 재적재 때 중복된다.
    null_keys = [column for column in key if frame[column].has_nulls()]
    if null_keys:
        raise LoadError(f"{schema}.{table} 적재 실패 (키에 NULL: {', '.join(null_keys)})")

    target = f"{_quote(schema)}.{_quote(table)}"
    conflict_key = ", ".join(_quote(column) for column in key)
    con.register(_INCOMING_VIEW, frame)
    try:
        con.execute("BEGIN")
        try:
            row = con.execute(
                f"INSERT INTO {target} BY NAME SELECT * FROM {_INCOMING_VIEW} "
                f"ON CONFLICT ({conflict_key}) DO NOTHING"
            ).fetchone()
            con.execute("COMMIT")
        except duckdb.Error as error:
            # COMMIT이 실패하면 트랜잭션이 이미 끝나 있어 ROLLBACK도 실패한다.
            with suppress(duckdb.Error):
                con.execute("ROLLBACK")
            # DuckDB 메시지에는 실패한 값이 들어갈 수 있어 오류 종류만 남긴다.
            raise LoadError(f"{schema}.{table} 적재 실패 ({type(error).__name__})") from None
    finally:
        con.unregister(_INCOMING_VIEW)
    if row is None:
        raise LoadError(f"{schema}.{table} 적재 결과를 확인할 수 없음")
    return int(row[0])


def sync_table(
    con: duckdb.DuckDBPyConnection,
    table: str,
    rows: Sequence[tuple[object, ...]],
    loaded_at: datetime,
) -> bool:
    """표를 ``rows`` 와 같게 맞추고, 바꿨는지 돌려준다. 내용이 같으면 적재 시각도 그대로다.

    ``rows`` 의 값은 표의 컬럼 순서이고 마지막 ``_loaded_at`` 은 뺀다. 오류에는 값이 들어갈 수
    있으므로 호출하는 쪽이 ``duckdb.Error`` 의 종류만 알린다.
    """
    stored = con.execute(f"SELECT * EXCLUDE (_loaded_at) FROM {table}").fetchall()
    if Counter(stored) == Counter(rows):
        return False
    con.execute("BEGIN")
    try:
        con.execute(f"DELETE FROM {table}")
        # 한 행씩 넣으면 환율 5만 행에 10초가 걸린다.
        for part in batched(rows, _INSERT_ROWS, strict=False):
            values = f"({', '.join('?' * (len(part[0]) + 1))})"
            con.execute(
                f"INSERT INTO {table} VALUES {', '.join([values] * len(part))}",
                [value for row in part for value in (*row, loaded_at)],
            )
        con.execute("COMMIT")
    except duckdb.Error:
        with suppress(duckdb.Error):
            con.execute("ROLLBACK")
        raise
    return True


def _quote(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'
