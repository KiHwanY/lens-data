"""독서 기록 읽기와 적재. 지어낸 책만 쓴다."""

import shutil
from datetime import date
from pathlib import Path

import pytest

from ingestion import warehouse
from ingestion.__main__ import main
from ingestion.reading import load_books

FIXTURE = warehouse.REPO_ROOT / "tests" / "fixtures" / "raw" / "reading" / "books.csv"
TEMPLATE = warehouse.REPO_ROOT / "ingestion" / "templates" / "books.csv"
HEADER = "제목,시작일,완독일,쪽수"
TODAY = date(2026, 12, 22)
ROWS = (
    "SELECT title, started_on::VARCHAR, finished_on::VARCHAR, pages, _source_row_number "
    "FROM raw.reading_books ORDER BY _source_row_number"
)


@pytest.fixture
def raw(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setenv(warehouse.DUCKDB_PATH_ENV, str(tmp_path / "db" / "lens.duckdb"))
    monkeypatch.chdir(tmp_path)
    (tmp_path / "raw" / "reading").mkdir(parents=True)
    return tmp_path / "raw"


def write(raw: Path, content: str | bytes, name: str = "books.csv") -> Path:
    path = raw / "reading" / name
    path.write_bytes(content if isinstance(content, bytes) else content.encode())
    return path


def run(raw: Path) -> int:
    return main(["reading", "--raw-dir", str(raw)])


def query(sql: str) -> list[tuple[object, ...]]:
    con = warehouse.connect(read_only=True)
    try:
        return con.execute(sql).fetchall()
    finally:
        con.close()


def test_table_follows_the_file(raw: Path) -> None:
    text = FIXTURE.read_text(encoding="utf-8")
    write(raw, text)
    assert run(raw) == 0
    before = query(ROWS)
    assert before == [
        ("가짜 소설", "2026-01-02", "2026-01-10", 320, 2),
        ("없는 역사책", "2026-01-05", "2026-01-10", None, 3),
        ("상상 과학책", "2026-02-01", None, 250, 4),
        ("가짜 소설", "2026-02-03", "2026-02-20", 320, 5),
        ("지루한 책", "2026-01-20", None, 500, 6),
    ]
    loaded = query("SELECT DISTINCT _loaded_at::VARCHAR FROM raw.reading_books")
    assert run(raw) == 0
    assert query("SELECT DISTINCT _loaded_at::VARCHAR FROM raw.reading_books") == loaded

    # 완독일을 채우면 행이 늘지 않고 바뀐다.
    write(raw, text.replace("2026-02-01,,250", "2026-02-01,2026-02-25,250"))
    assert run(raw) == 0
    changed = query(ROWS)
    assert len(changed) == 5
    assert changed[2] == ("상상 과학책", "2026-02-01", "2026-02-25", 250, 4)

    # 줄이나 파일을 지우면 표에서도 사라진다.
    write(raw, "\n".join(text.splitlines()[:2]))
    assert run(raw) == 0
    assert query(ROWS) == before[:1]
    (raw / "reading" / "books.csv").unlink()
    assert run(raw) == 0
    assert query(ROWS) == []


def test_template_and_missing_folder_mean_no_books(
    raw: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    shutil.copyfile(TEMPLATE, raw / "reading" / "books.csv")
    assert TEMPLATE.read_bytes().startswith(b"\xef\xbb\xbf")
    assert run(raw) == 0
    assert "독서 기록 0줄" in capsys.readouterr().out
    shutil.rmtree(raw / "reading")
    assert run(raw) == 0
    assert "파일 없음" in capsys.readouterr().out


@pytest.mark.parametrize("encoding", ["utf-8", "utf-8-sig", "cp949"])
def test_title_alone_is_enough_and_other_columns_are_ignored(raw: Path, encoding: str) -> None:
    text = "메모,쪽수,제목,완독일,시작일\n비밀메모,, 가짜 책 ,,\n\n,,다른 책,2026-12-22,\n"
    write(raw, text.encode(encoding))
    file = load_books(raw, TODAY)
    assert file is not None
    assert file.unread_columns == 1
    assert [(b.line, b.title, b.started_on, b.finished_on, b.pages) for b in file.books] == [
        (2, "가짜 책", None, None, None),
        (4, "다른 책", None, TODAY, None),
    ]


@pytest.mark.parametrize(
    ("body", "reason"),
    [
        ("비밀제목,2026/01/05,,", "2행 시작일"),
        ("비밀제목,2026-02-30,,", "2행 시작일"),
        ("비밀제목,2026-01-05,2026-01-04,", "2행 완독일 - 시작일보다 빠름"),
        ("비밀제목,,2999-01-01,", "2행 완독일 - 오늘보다 늦음"),
        ("비밀제목,,,0", "2행 쪽수"),
        ("비밀제목,,,삼백", "2행 쪽수"),
        ("비밀제목,,,３００", "2행 쪽수"),
        (",2026-01-05,,", "2행 제목 - 비어 있음"),
        ("비밀제목,2026-01-05", "2행 - 칸 수가"),
        ("비밀제목,2026-01-05,,\n비밀 제목,2026-01-05,,", "3행 제목 - 2행과"),
        ("비밀제목,,,\n비밀제목,,,", "3행 제목 - 2행과"),
        ('"비밀제목,,,', "CSV 형식이 잘못됨"),
        ("비밀제목,x,,\n" * 25, "그 밖에 오류 5건"),
    ],
)
def test_bad_line_changes_nothing_and_hides_title(
    raw: Path, capsys: pytest.CaptureFixture[str], body: str, reason: str
) -> None:
    write(raw, FIXTURE.read_bytes())
    assert run(raw) == 0
    before = query(ROWS)
    capsys.readouterr()
    write(raw, f"{HEADER}\n{body}\n")
    assert run(raw) == 1
    output = capsys.readouterr()
    assert reason in output.err
    assert "비밀" not in output.err + output.out
    assert query(ROWS) == before


@pytest.mark.parametrize(
    ("content", "name"),
    [
        ("비밀제목,2026-01-05,,\n", "books.csv"),
        ("제목,시작일,완독일\n비밀제목,,\n", "books.csv"),
        ("제목,제목,시작일,완독일,쪽수\n비밀제목,,,,\n", "books.csv"),
        ("", "books.csv"),
        (f"{HEADER}\n", "비밀제목.csv"),
    ],
)
def test_bad_file_is_reported_without_title(
    raw: Path, capsys: pytest.CaptureFixture[str], content: str, name: str
) -> None:
    write(raw, content, name)
    assert run(raw) == 1
    output = capsys.readouterr()
    assert "reading" in output.err
    assert "비밀" not in output.err
