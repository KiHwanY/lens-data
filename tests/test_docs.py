"""README의 문서 표와 문서끼리의 링크. 빠진 문서와 깨진 링크를 잡는다."""

import posixpath
import re
import subprocess

from ingestion.warehouse import REPO_ROOT


def files(pattern: str) -> list[str]:
    """git이 관리하는 파일과, 아직 커밋하지 않은 새 파일."""
    listed = subprocess.run(
        ["git", "ls-files", "-z", "-co", "--exclude-standard", "--", pattern],
        cwd=REPO_ROOT,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.split("\0")
    return [name for name in listed if name and (REPO_ROOT / name).is_file()]


def prose(name: str) -> str:
    """코드 블록을 뺀 글."""
    text = (REPO_ROOT / name).read_text(encoding="utf-8")
    return re.sub(r"```.*?```", "", text, flags=re.DOTALL)


def links(text: str) -> list[str]:
    """상대 링크."""
    found = re.findall(r"\]\(([^)\s]+)\)", re.sub(r"`[^`\n]*`", "", text))
    return [link for link in found if not re.match(r"[a-z]+:", link)]


def anchors(name: str) -> set[str]:
    headings = re.findall(r"^#+ (.+)$", prose(name), flags=re.MULTILINE)
    return {re.sub(r"[^\w\- ]", "", title.lower()).replace(" ", "-") for title in headings}


def test_readme_lists_every_document() -> None:
    names = set(files("*.md"))
    assert "docs/architecture.md" in names
    # 본문이나 상태 표에만 있는 링크는 세지 않는다.
    table = prose("README.md").split("\n## 문서\n")[1]
    assert names - {"README.md"} == set(links(table))


def test_links_point_to_existing_files_and_headings() -> None:
    # 파일 시스템 대신 git의 목록과 비교한다. macOS는 대소문자가 달라도 열린다.
    known = set(files("*"))
    broken = []
    for name in files("*.md"):
        for link in links(prose(name)):
            target, _, anchor = link.partition("#")
            path = posixpath.normpath(posixpath.join(posixpath.dirname(name), target))
            path = path if target else name
            is_folder = any(file.startswith(f"{path}/") for file in known)
            if not (path in known or is_folder) or (anchor and anchor not in anchors(path)):
                broken.append(f"{name}: {link}")
    assert broken == []
