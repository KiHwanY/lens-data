# 001. 도구 버전과 호환성

- 상태: 승인 (2026-12-22). 리포트 도구(4절)는 2026-12-24에 승인
- 확인 날짜: 2026-12-22. 아래 모든 링크와 버전은 이 날짜에 조회했다. 4절은 2026-12-23에 다시 조회했다.
- 대상 환경: macOS arm64, uv 0.14.0, Node v26.13.0, npm 11.20.0

표기: **[확인]** 원문(패키지 메타데이터, 공식 문서, 소스)에서 읽은 사실 / **[추론]** 확인한 사실에서 끌어낸 판단 / **[미확인]** 설치·실행해야 알 수 있음 (7절에 검증 항목으로 정리)

## 1. 결론

1. Python 쪽 스택은 최신 안정 버전끼리 함께 쓸 수 있다. 의존성 제약을 모두 만족하는 조합이 존재한다.
2. Python은 **3.13** 으로 고정한다.
3. dbt는 **dbt-core 1.12.x + dbt-duckdb 1.12.0** 으로 가고, 2.x로 넘어가지 않게 상한을 건다.
4. **Evidence는 확정 스택대로 쓰기 어렵다.** 로컬 DuckDB를 읽는 npm 버전은 폐기 예정으로 안내되고, 새 버전 문서에는 로컬 DuckDB 커넥터가 없다. **Python(Jinja2)으로 HTML을 직접 만들기로 했다. 스택 변경이며 사용자가 승인했다** (4절).
5. dbt와 Dagster는 사용 통계를 기본으로 외부에 보낸다. "개인 데이터는 로컬 밖으로 나가지 않는다" 원칙에 맞춰 끈다 (5절).

## 2. 추천 버전

| 도구 | 추천 버전 | 배포일 | requires-python | 근거 |
| --- | --- | --- | --- | --- |
| Python | 3.13 (최신 패치 3.13.18) | 2026-10-25 | - | [endoflife.date](https://endoflife.date/python) |
| uv | 0.14.0 (설치된 값 = 최신) | 2026-12-17 | - | [PyPI](https://pypi.org/project/uv/0.14.0/) |
| polars | 2.2.0 | 2026-11-24 | >=3.11 | [PyPI](https://pypi.org/project/polars/2.2.0/) |
| pyarrow | 27.0.0 | 2026-12-21 | >=3.11 | [PyPI](https://pypi.org/project/pyarrow/27.0.0/) |
| duckdb | 2.0.1 | 2026-11-20 | >=3.11 | [PyPI](https://pypi.org/project/duckdb/2.0.1/) |
| dbt-core | 1.12.8 (`>=1.12.8,<1.13`) | 2026-12-02 | >=3.10 | [PyPI](https://pypi.org/project/dbt-core/1.12.8/) |
| dbt-duckdb | 1.12.0 | 2026-12-14 | >=3.11 | [PyPI](https://pypi.org/project/dbt-duckdb/1.12.0/) |
| dagster, dagster-webserver | 1.13.35 | 2026-12-18 | >=3.11,<3.15 | [PyPI](https://pypi.org/project/dagster/1.13.35/) |
| dagster-dbt | 0.29.35 | 2026-12-18 | >=3.11,<3.15 | [PyPI](https://pypi.org/project/dagster-dbt/0.29.35/) |
| pandera[polars] | 0.37.1 | 2026-12-17 | >=3.10 | [PyPI](https://pypi.org/project/pandera/0.37.1/) |
| python-dotenv | 1.2.4 | - | - | 1단계에서 직접 의존성으로 추가. dbt와 같은 방식으로 `.env` 를 읽는다. 이미 dbt-core와 dagster가 설치하던 패키지다 ([PyPI](https://pypi.org/project/python-dotenv/1.2.4/)) |
| pytest | 9.2.0 | 2026-10-27 | >=3.10 | [PyPI](https://pypi.org/project/pytest/9.2.0/) |
| ruff | 0.17.8 | 2026-12-17 | >=3.7 | [PyPI](https://pypi.org/project/ruff/0.17.8/) |
| mypy | 2.5.0 | 2026-12-16 | >=3.10 | [PyPI](https://pypi.org/project/mypy/2.5.0/) |
| jinja2 (리포트, 4절) | 3.1.6 | 2025-03-05 | - | 이미 `uv.lock` 에 있음 ([PyPI](https://pypi.org/project/Jinja2/3.1.6/)) |

- `dagster-duckdb`(0.29.35)는 0단계에 넣지 않는다. 적재는 자체 연결 유틸로 한다. 필요하면 3단계에서 추가하며, 제약은 `dagster==1.13.35` 와 상한 없는 `duckdb` 라서 충돌하지 않는다 **[확인]** ([PyPI](https://pypi.org/project/dagster-duckdb/0.29.35/)).
- `dagster-duckdb-polars` 는 쓰지 않는다. 같은 이유이고 `polars[pyarrow]` 외에 얻는 것이 없다.
- 직접 의존성은 호환 범위로 선언하고 정확한 버전은 커밋된 `uv.lock` 이 고정한다. dbt-core에는 반드시 `<1.13` 을 건다. Dagster 계열은 같은 릴리스끼리 서로 `==` 로 묶이므로 함께 올린다.

## 3. 호환성 판정

### 3.1 전체 조합 — 가능

PyPI 메타데이터의 `requires-dist` 를 전이 의존성까지 따라가 제약을 대조했다. 설치는 하지 않았다.

- Python 3.12 / 3.13 / 3.14 모두에서 위 버전 조합의 해가 존재한다. 전체 127개 패키지 **[확인: 메타데이터 대조, `dagster-duckdb` 포함]**
- 일부 전이 의존성은 최신이 아니라 낮은 버전이 선택되어야 한다. uv가 자동으로 고를 것으로 본다 **[추론]**
  - `protobuf` 6.33.6: dbt-adapters와 dbt-common이 `<7.0` 을 요구하므로 `grpcio-health-checking` 은 1.81.2로 내려간다(최신 1.86.1은 protobuf `>=7.35.1` 요구)
  - `gql` 4.0.0: 최신 4.4.0은 `graphql-core>=3.3.0a3`, graphene은 `<3.3` 을 요구한다

### 3.2 dbt-duckdb ↔ DuckDB ↔ dbt-core — 호환

- dbt-duckdb 1.12.0은 `dbt-core>=1.8.0`, `duckdb>=1.1.0` 을 요구한다 **[확인]** ([PyPI](https://pypi.org/project/dbt-duckdb/1.12.0/))
- 1.12.0 릴리스의 자체 잠금 파일은 duckdb 2.0.1, dbt-core 1.12.6을 쓴다 **[확인]** ([uv.lock](https://github.com/duckdb/dbt-duckdb/blob/1.12.0/uv.lock)). 추천 조합과 거의 같은 버전으로 개발된 셈이다.
- **주의**: dbt-duckdb에는 `dbt-core` 상한이 없다. 상한은 우리가 걸어야 한다.
- dbt-core 1.12는 `dbt-core-experimental-parser>=2.0.11` 을 항상 요구한다. 이 패키지의 2.0.15는 PyPI에 약 5KB의 sdist만 있고, 설치할 때 GitHub 릴리스에서 플랫폼별 wheel을 내려받아 sha256을 대조한다 **[확인: sdist 내용]** ([PyPI](https://pypi.org/project/dbt-core-experimental-parser/2.0.15/)). 결과:
  - 첫 `uv sync` 에 github.com 접근이 필요하다
  - uv의 `no-build` 설정을 켜면 설치가 실패한다 **[추론]**

### 3.3 dagster-dbt ↔ dbt-core ↔ dagster — 호환

- dagster-dbt 0.29.35는 `dagster==1.13.35` 를 요구한다. extra `dbt-core` 의 범위는 `>=1.7,<1.13` 이고 Python 3.14에서는 `>=1.12,<1.13` 이다 **[확인]**. 1.12.8은 두 범위에 모두 든다.
- 이 범위가 dbt-core를 `<1.13` 으로 고정하는 직접 근거다.

### 3.4 dbt v2(Fusion) 영향 — 지금은 1.x 유지

확인한 사실:

- dbt v2는 Rust로 다시 쓴 버전이며 2026-09-14에 2.0이 나왔다. v1.12 지원은 **2027-07-15** 까지다 ([버전 안내](https://docs.getdbt.com/docs/dbt-versions/core))
- PyPI에서 `dbt` 는 v2(2.0.20), `dbt-core` 의 안정 버전은 v1(1.12.8)이다. `dbt-core` 이름은 장기적으로 폐기 예정이라고 안내한다 ([dbt](https://pypi.org/project/dbt/), [dbt-core 2.0.0rc15](https://pypi.org/project/dbt-core/2.0.0rc15/))
- v2는 DuckDB 어댑터를 내장하고, CLI 기준 정식 지원이다. 다만 dbt-duckdb의 일부 기능은 아직 지원하지 않는다 ([DuckDB 설정](https://docs.getdbt.com/docs/local/connect-data-platform/duckdb-setup), [지원 플랫폼](https://docs.getdbt.com/docs/supported-data-platforms))
- dagster-dbt의 v2 지원은 베타다 ([Dagster 1.13.32 릴리스](https://github.com/dagster-io/dagster/releases/tag/1.13.32))

판단: 확정 스택(dbt-core + dbt-duckdb)을 유지한다. Dagster 통합이 베타를 벗어나거나 2027-07이 가까워지면 이전을 다시 검토한다. `uv add dbt` 는 v2를 설치하므로 쓰지 않는다. dbt 1.12의 `dbt parse --use-v2-parser` 로 이전 가능성을 미리 점검할 수 있다 ([안내](https://docs.getdbt.com/blog/dbt-core-v2-is-here)).

### 3.5 Python 버전 — 3.13 추천

| 버전 | 판정 | 이유 |
| --- | --- | --- |
| 3.12 | 가능 | 보안 지원 2028-10까지 |
| **3.13** | **추천** | 조사한 패키지가 `dbt-core-experimental-parser` 를 빼고 모두 macOS arm64용 wheel을 제공한다. 보안 지원 2029-10까지 |
| 3.14 | 보류 | Dagster가 요구하는 `watchdog<7` 의 최신 6.0.0에 cp314 macOS wheel이 없어 소스 빌드가 필요하다 ([PyPI](https://pypi.org/project/watchdog/6.0.0/)) |
| 3.15 | 불가 | Dagster가 `<3.15` |

지원 기간 근거: [endoflife.date](https://endoflife.date/python). `requires-python` 은 `>=3.13,<3.14` 로 두고 `.python-version` 에 3.13을 적는다. "3.12+" 규칙 안에 있다.

### 3.6 Pandera ↔ Polars — 제약상 호환

- pandera 0.37.1의 extra `polars` 는 `polars>=1.20.0` 이고 상한이 없다 **[확인]** ([pyproject](https://github.com/unionai-oss/pandera/blob/v0.37.1/pyproject.toml))
- Polars 2.x를 명시적으로 지원한다는 문구는 찾지 못했다 **[미확인]** → V3

### 3.7 Polars → DuckDB 적재와 pyarrow — 필요

- DuckDB 2.0 문서는 Polars 연동에 `pyarrow` 가 설치되어 있어야 한다고 밝히고 `duckdb 'polars[pyarrow]'` 설치를 안내한다 **[확인]** ([문서](https://duckdb.org/docs/2.0/guides/python/polars.html))
- `duckdb` 와 `polars` 는 pyarrow를 필수 의존성으로 끌어오지 않는다 **[확인]**. `polars[pyarrow]` 로 직접 선언한다.
- duckdb-python 2.0에서 `con.execute(...)` 결과의 `.pl()` 이 없어졌다. `con.sql(...).pl()` 을 쓴다 **[확인]** ([릴리스 노트](https://github.com/duckdb/duckdb-python/releases/tag/v2.0.0))
- `TIMESTAMPTZ` 를 `fetchall()` 등으로 Python 객체로 꺼내려면 `pytz` 가 필요하다 **[확인]** ([변환 문서](https://duckdb.org/docs/2.0/clients/python/conversion.html)). 테스트에서는 `.pl()` 로 읽는다.
- KST 변환에 필요한 `icu` 확장은 Python 패키지의 빌드 설정에 들어 있다 **[확인]** ([pyproject](https://github.com/duckdb/duckdb-python/blob/v2.0.1/pyproject.toml)). 네트워크 없이 동작하는지는 V4에서 본다.

### 3.8 DuckDB 저장 포맷 — 1.x 리더와 호환되지 않음

- DuckDB 2.0이 새로 만드는 파일은 v2.0.0 포맷이고, **2.0 이전 버전은 이 파일을 열 수 없다** **[확인]** ([문서](https://duckdb.org/docs/2.0/internals/storage.html))
- 최신 버전은 이전 버전이 만든 파일을 읽을 수 있다. 1.x에서 읽을 파일은 `STORAGE_VERSION` 또는 `storage_compatibility_version` 을 지정해 만들 수 있다 **[확인]** (같은 문서)

판단: 기본 포맷을 그대로 쓴다. 웨어하우스 파일은 원본에서 다시 만들 수 있으므로 포맷을 바꿔야 해도 재생성하면 된다. 1.x 리더가 필요한 도구에는 marts를 Parquet으로 넘긴다 (4절).

DuckDB 2.0은 나온 지 두 달이고 Python 바인딩이 다시 작성되었다. V1~V5에서 문제가 나오면 **duckdb 1.5.6** 으로 내린다. 1.5 계열 지원은 2027-03까지다 ([endoflife.date](https://endoflife.date/duckdb)).

### 3.9 타입 체커 — mypy 추천

| | mypy 2.5.0 | pyright 1.1.414 |
| --- | --- | --- |
| 배포 | macOS arm64용 wheel | PyPI 패키지는 `nodeenv` 에 의존하는 래퍼 |
| 최근 배포 | 2026-12-16 | 2026-09-10 |

mypy를 고른 이유는 Python wheel만으로 설치되고 `uv.lock` 하나로 버전이 고정되기 때문이다. pyright는 Node 런타임을 따로 거친다. 라이브러리별 타입 품질은 비교하지 않았다 **[미확인]** → V6. 근거: [mypy](https://pypi.org/project/mypy/2.5.0/), [pyright](https://pypi.org/project/pyright/1.1.414/).

### 3.10 pandas 전이 의존성 — 없음

추천 조합의 의존성 트리에 `pandas` 도 `numpy` 도 없다 **[확인: 메타데이터 대조]**. pandas는 `duckdb[all]`, `polars[pandas]`, `polars[all]`, `polars[sqlalchemy]`, `pandera[pandas]` 같은 extra로만 들어온다. 이 extra들은 쓰지 않는다. `uv.lock` 검사와 ruff의 금지 import 규칙(TID251)으로 막는다.

## 4. 리포트 도구 — Python + Jinja2

### Evidence의 현재 상태 (2026-12-23에 다시 확인)

| | 기존 Evidence (npm) | 새 Evidence (CLI) |
| --- | --- | --- |
| 버전 | 여전히 `@evidence-dev/evidence` 40.1.8 (2026-02-06). MIT **[확인]** | 별도 CLI. 정확한 최신 버전은 **[미확인]**. MIT **[확인]** |
| 상태 | 공식 템플릿의 `npm run dev`, `build` 가 폐기 안내만 출력한다 (2026-12-22 확인) | 현재 README와 문서가 안내하는 방식 |
| 로컬 DuckDB 파일 | 지원. 단 DuckDB 1.x 포맷 | **아직 안 됨.** 커넥터 목록에 DuckDB가 없다. [PR #3377](https://github.com/evidence-dev/evidence/pull/3377)은 2026-11-11에 열린 뒤 병합도 검토도 없고, 댓글은 자동 댓글 하나뿐이다 **[확인]** |
| 결과물 | 정적 사이트. 브라우저에서 DuckDB(WASM)로 조회 | 문서끼리 여전히 다르다. README는 "생성된 정적 사이트를 직접 호스팅", 이전 안내는 "빌드 없음, 페이지를 열 때 쿼리 실행". 명령 목록에는 `build` 가 없고 `serve` 가 있다 **[확인]** |
| 보안 | `@sveltejs/kit` 2.8.4를 정확한 버전으로 고정한다. 2.20.6에서 고친 XSS 취약점([GHSA-6q87-84jw-cjhp](https://github.com/advisories/GHSA-6q87-84jw-cjhp), 중간)의 범위에 든다 **[확인]**. 혼자 보는 정적 파일에서 실제 위험은 작다 **[추론]** | 설치 방법이 원격 스크립트 실행(`curl … \| sh`)이다 **[확인]** |

근거: [npm](https://registry.npmjs.org/@evidence-dev/evidence), [템플릿 package.json](https://github.com/evidence-dev/template/blob/main/package.json), [README](https://github.com/evidence-dev/evidence), [문서 목록](https://docs.evidence.dev/llms.txt), [명령 목록](https://docs.evidence.dev/cli/commands), [이전 안내](https://docs.evidence.dev/migration-guide), [기존 DuckDB 문서](https://legacy-docs.evidence.dev/core-concepts/data-sources/duckdb/). 문서 목록의 "Flat Files"가 로컬 파일을 외부로 올리는지는 **[미확인]** 이다.

기존 버전을 쓸 때의 호환성:

- **DuckDB 파일**: `@evidence-dev/duckdb` 2.0.1은 `@duckdb/node-api@^1.4.2-r.1` 을 요구해 2.x를 쓸 수 없다 **[확인]** ([npm](https://registry.npmjs.org/@evidence-dev/duckdb)). 따라서 Python 쪽 DuckDB 2.0이 기본 포맷으로 만든 파일을 **직접 읽을 수 없다** **[추론: 3.8과 결합]**
- **Node 26**: 선언된 조건은 `node >=18` 이고, 함께 쓰는 vite 5.4.21도 `^18 || >=20` 이라 메타데이터상 막히지 않는다 **[확인]**. 실제 동작은 **[미확인]** → V8

### 대안

| 안 | 유지보수, 라이선스 | 새로 설치할 것 | 외부 요청과 `file://` | DuckDB 2.0.1 | 판단 |
| --- | --- | --- | --- | --- | --- |
| A. 기존 Evidence 40.1.8 | 10개월 넘게 새 버전 없음. MIT | Node 패키지 트리 전체 | 외부 요청과 `file://` 동작 모두 **[미확인]** | 직접 못 읽음. Parquet 필요 | 멈춘 도구에 새로 기대게 된다 |
| B. 새 Evidence CLI | 현재 공식으로 안내하는 쪽. MIT | 별도 실행 파일 | 명령 목록으로 보면 서버(`serve`)가 필요하다 **[추론]**. 사용 통계를 꺼야 한다 | 커넥터 없음 | **지금은 쓸 수 없다** |
| C1. marimo | 활발. 0.26.1 (2026-12-03). Apache-2.0 | Python 필수 의존성 18개 안팎. pandas 없음 | WASM 내보내기는 `file://` 로 열 수 없고 인터넷이 필요하다 **[확인: [문서](https://docs.marimo.io/guides/exporting/webassembly_html/)]**. 정적 HTML은 JavaScript로 그리며 CDN을 쓰는지는 **[미확인: [문서](https://docs.marimo.io/guides/exporting/static_html/)]** | 가능 **[추론]** | 대화형 노트북이 목적이라 고정된 리포트에는 크다 |
| C2. Observable Framework | 저장소의 마지막 변경 2026-05-15, 최신 1.13.4 (2026-03-02). ISC | npm 직접 의존성 44개 **[확인: [npm](https://registry.npmjs.org/@observablehq/framework/1.13.4)]** | 공식 안내가 웹 서버로 보라고 한다 ([문서](https://observablehq.com/framework/contributing)) | Parquet 필요 **[추론]** | A와 같은 문제 |
| C3. Quarto | 활발. 1.11.10 (2026-12-21) **[확인: [릴리스](https://github.com/quarto-dev/quarto-cli/releases/tag/v1.11.10)]**. 라이선스는 확인하지 않음 | macOS 설치 파일 237MB와 `jupyter` **[확인: [문서](https://quarto.org/docs/computations/python.html)]** | `embed-resources` 로 파일 하나에 담으면 네트워크가 필요 없다 **[확인: [문서](https://quarto.org/docs/output-formats/html-basics.html)]** | 가능 **[추론]** | 다른 도구를 쓴다면 첫 후보. `uv.lock` 밖에서 버전을 따로 관리해야 한다 |
| **D. Python + Jinja2로 HTML 직접 생성** | Jinja2 3.1.6 (2025-03-05). BSD. PyPI에 알려진 취약점 없음 **[확인: [PyPI](https://pypi.org/pypi/jinja2/3.1.6/json)]** | **없음.** 이미 `uv.lock` 에 있고 타입 정보도 있다 **[확인]** | 스크립트와 외부 자원이 없는 파일 하나. 브라우저가 외부 요청을 막게 할 수 있다 | 같은 Python에서 직접 읽음 | **추천** |

### 결정: D. 확정 스택의 변경이다 (2026-12-24 사용자 승인)

- **무엇이 바뀌나**: 스택 표의 "Evidence (SQL + 마크다운 기반 정적 리포트)"가 "Python + Jinja2 정적 HTML"이 된다. Node와 npm이 필요 없어진다. 설계는 [stage-5.md](../stages/stage-5.md)에 있다.
- **왜**: 2026-12-22에는 "PR #3377이 병합되고 로컬 전용으로 쓸 수 있으면 새 Evidence, 아니면 다른 안을 비교한다"고 정했다. 병합되지 않았다. 필요한 화면은 표와 가로 막대뿐이라 차트 도구를 들일 이유가 작다. 기존 ruff, mypy, pytest가 리포트에도 그대로 적용된다.
- **잃는 것**: 필터와 확대 같은 상호작용, 미리 만들어진 차트. 화면을 바꾸려면 템플릿을 직접 고친다.
- **Parquet 경계는 없앤다.** 2026-12-22에는 도구가 DuckDB 1.x를 쓸 경우를 위해 "marts에서 내보낸 Parquet을 읽는다"를 전제로 두었다. D는 같은 DuckDB 2.0.1을 쓰고, dbt가 끝난 뒤 같은 잡에서 읽기 전용으로 열어 잠금도 겹치지 않는다. 남겨 두면 개인 데이터의 사본만 하나 더 생긴다. "리포트는 marts만 읽는다"는 원칙은 그대로다. A나 C2를 고르면 이 경계가 다시 필요하다.
- **되돌리기**: 리포트는 marts만 읽으므로 나중에 Evidence가 로컬 DuckDB를 지원하면 `reports/` 만 바꾸면 된다.
- 가짜 데이터로 만든 화면을 `file://` 로 열어 외부 요청 0건을 확인했다. 방법과 결과는 stage-5의 X1에 있다.

## 5. 외부 전송 차단

| 도구 | 기본값 | 조치 | 시점 |
| --- | --- | --- | --- |
| dbt 1.x | 사용 통계 전송 켜짐. 실행 정보와 모델 내용의 해시를 보내며, 모델 원문과 이름은 보내지 않는다고 밝힘 ([문서](https://docs.getdbt.com/reference/global-configs/usage-stats)) | `dbt_project.yml` 의 `flags.send_anonymous_usage_stats: false` | 0단계 |
| Dagster | 사용 통계를 수집하며 끄려면 설정이 필요. 파이프라인이 처리한 데이터와 자산 이름은 수집하지 않는다고 밝힘 ([문서](https://docs.dagster.io/about/telemetry)) | `dagster.yaml` 의 `telemetry.enabled: false` | 3단계에서 적용함 |
| Evidence CLI | 전송 켜짐 ([문서](https://docs.evidence.dev/cli)) | 채택하면 `EVIDENCE_TELEMETRY_DISABLED=1`. 4절에서 D를 골라 해당 없음 | 5단계 |

지출 데이터 자체가 전송된다는 뜻은 아니다. `docs/architecture.md` 의 "외부로 나가는 요청은 공공 API뿐" 이라는 원칙과 맞추기 위한 조치다.

## 6. dbt 실행 방식

확인한 동작:

- dbt 1.12는 `profiles.yml` 을 `--profiles-dir`, `DBT_PROFILES_DIR`, 현재 디렉터리, `~/.dbt/` 에서 찾는다. `--project-dir` 로 지정한 폴더는 자동으로 찾지 않는다 ([params.py](https://github.com/dbt-labs/dbt-core/blob/v1.12.8/core/dbt/cli/params.py), [resolvers.py](https://github.com/dbt-labs/dbt-core/blob/v1.12.8/core/dbt/cli/resolvers.py))
- 상대 `path` 는 **dbt를 실행한 위치 기준**으로 풀린다 **[확인: 2026-12-22 실행]**. 저장소 루트에서 `../data/warehouse/lens.duckdb` 로 빌드하면 저장소 바깥 경로를 열려다 실패했다. 설계 때는 dbt가 프로젝트 폴더로 이동한다고 판단했고 dbt-duckdb README도 `profiles.yml` 위치 기준이라고 적지만, `dbt build` 의 실제 동작은 달랐다.

결정: `profiles.yml` 은 `transform/` 에 두고 기본 `path` 는 저장소 루트 기준 `data/warehouse/lens.duckdb` 로 적는다. 저장소 루트에서 아래처럼 실행한다.

```bash
uv run dbt build --project-dir transform --profiles-dir transform
```

- 다른 폴더에서 실행하면 그 아래에 `data/warehouse/` 가 없으므로 `Cannot open file` 오류로 실패한다. 엉뚱한 곳에 DB를 만들지 않는다 **[확인: `transform/` 에서 실행]**.
- dbt 1.12는 실행 위치의 `.env` 를 자동으로 읽는다. 1단계부터 ingestion도 같은 방식으로 읽으므로 `LENS_DUCKDB_PATH` 를 `.env` 에 적어도 두 도구가 같은 DB를 쓴다 **[확인: 테스트]**. 셸 환경변수가 우선한다.
- 실행 위치를 바꿔야 하면 `LENS_DUCKDB_PATH` 에 절대 경로를 준다. Dagster는 dbt를 `transform/` 에서 실행하므로 `orchestration/assets.py` 가 이 방법을 쓴다.
- `dagster` 명령은 셸 환경변수보다 `.env` 를 우선한다(실행해 확인). ingestion과 dbt는 반대다.

### Apple 건강 XML: 표준 라이브러리 (4단계)

- `xml.parsers.expat` 으로 흘려 읽는다. `lxml` 같은 새 의존성은 두지 않는다. 필요한 것은 태그 몇 개의 속성뿐이다.
- 가짜로 만든 1GB XML을 8초에, 최대 메모리 26MB로 읽었다 **[확인: 실행]**. Expat 버전은 2.11.0이다.
- `DOCTYPE` 은 해석하지 않고 잘라내므로 엔티티 공격이 생길 수 없다.

### HTTP: 표준 라이브러리 `urllib` (4단계)

- 주 1회 GET 두 번뿐이라 `httpx` 나 `requests` 를 더하지 않는다. `httpx` 는 요청 주소를 INFO 로그에 남기는데, 날씨 주소에는 위치가 있다.
- uv가 설치한 Python은 macOS의 인증서 목록을 찾지 못해 검증에 실패했다 **[확인: 실행]**. 이미 `uv.lock` 에 있던 `certifi` 를 직접 의존성으로 선언해 그 목록을 쓴다. 검증은 끄지 않는다. 새로 설치되는 패키지는 없다.

## 7. 구현 단계 검증 항목

실제 설치로만 확인된다. V1~V7은 2026-12-22 0단계 구현에서 확인했다.

| 번호 | 확인할 것 | 방법 | 실패하면 | 결과 |
| --- | --- | --- | --- | --- |
| V1 | uv가 전체 조합을 해석하고 설치 | `uv sync` | 충돌 패키지 확인 후 버전 재검토 | 통과. 126개 패키지 설치, 충돌 없음 |
| V2 | duckdb 2.0.1 + polars 2.2.0 적재와 조회 | stage-0 AC4 | duckdb 1.5.6 | 통과. 적재·재적재·타입 왕복 테스트 |
| V3 | pandas·numpy 없이 `pandera.polars` 가 Polars 2.2.0을 검증 | stage-0 AC4 | polars 하향 | 통과. pandas·numpy 없이 스키마 검증 동작 |
| V4 | `icu` 가 내장되어 `TimeZone='Asia/Seoul'` 이 추가 설치 없이 동작 | stage-0 AC4 | 원인 확인 후 확장 설치 방식 결정 | 통과. 확장 자동 설치·로드를 끈 상태에서 동작 |
| V5 | dbt-core 1.12.8 + dbt-duckdb 1.12.0 + duckdb 2.0.1 빌드 | stage-0 AC5 | duckdb 1.5.6 | 통과. PASS=6. 상대 경로 해석은 6절대로 수정 |
| V6 | mypy strict에서 duckdb, polars, pandera 타입 사용 | stage-0 AC3 | 해당 모듈만 예외 처리하고 이유 기록 | 통과. 예외 설정 없음. `.pl()` 이 `Any` 를 돌려줘 받는 쪽에 타입을 적음 |
| V7 | dagster, dagster-dbt가 같은 환경에서 import | stage-0 AC1 | 버전 재검토 | 통과. dagster-webserver 포함 |
| V8 | 기존 Evidence의 Node 26 동작과 Parquet 읽기 | 5단계 시제품 | 4절의 다른 안 | 확인하지 않음. 4절에서 D를 골라 필요 없음 |

## 8. 버전 갱신 규칙

- 단계 도중에는 버전을 올리지 않는다. 6단계 뒤에는 보안 문제, 새 기능, 지원 종료처럼 필요할 때만 올리고 `uv.lock` 갱신을 별도 커밋으로 한다. dbt는 2027년 6월에 다시 정한다.
- dbt-core 1.13 이상, dbt v2, DuckDB의 주 버전 변경은 이 문서를 먼저 고치고 승인받는다.
