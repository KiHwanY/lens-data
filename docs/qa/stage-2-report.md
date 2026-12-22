# Stage 2 QA 보고서

- 실행 일시(KST): 2026-12-22 13:21 ~ 13:25 (`date` 로 확인)
- 대상: `main` 브랜치, 커밋 `704c51a` 위의 스테이징된 미커밋 작업 트리 (이 보고서를 쓰기 전 미스테이징·미추적 파일 없음)
- 종합 판정: **통과** (AC1~AC18 통과. 필수 시나리오 4(Dagster)는 2단계에 해당 없음)

## 실행 조건

`LENS_DUCKDB_PATH`, `DBT_TARGET_PATH`, `DBT_LOG_PATH` 를 스크래치패드의 `qa_s2/` 아래로 지정했다. 서로 독립인 AC는 DB와 target 폴더를 나눠 동시에 실행했다. `ingest` 와 `build` 는 완료 기준 절의 명령을 검사 스크립트에서 그대로 호출했다. `.env` 는 없었다. 모든 입력은 가짜 데이터이고 `unclassified` 와 거래 조회는 임시 DB에만 실행했다.

mart의 기대값은 `docs/stages/stage-2.md` 의 손 검산 표를 기준으로 했다(테스트 코드의 기대값을 쓰지 않았다). AC6의 첫 실행은 검사 스크립트가 업종별 표의 행까지 기대값에 넣어(24행) AC6, AC8, AC9가 실패로 표시됐다. 카테고리별 표만 읽도록 고쳐(23행) 새 DB에서 AC6~AC9를 다시 실행했고 아래 결과는 그 실행의 것이다.

## 완료 기준

| 기준 | 결과 | 근거 |
| --- | --- | --- |
| AC1 동기화, lint, 타입, 테스트 | 통과 | `uv sync --locked` 종료 0. `ruff check .` 통과. `ruff format --check .` 29 files. `mypy` 16 files 문제 없음. pytest를 6묶음으로 동시에 실행: 8 + 3 + 3 + 3 + 27 + 110 = **154 passed**, 실패 0, 건너뜀 0, 모두 종료 0. 수집된 전체 수도 154. `uv.lock` 해시 불변, pandas 0건. 단일 `uv run pytest` 는 실행하지 않았다 |
| AC2 `ingest` | 통과 | 종료 0, "파일 6개, 신규 32행", "개인 분류 규칙 9개". raw 거래 32행, 규칙 9행 |
| AC3 `build` | 통과 | 종료 0, `PASS=65 WARN=0 ERROR=0 SKIP=0 TOTAL=65` |
| AC4 카테고리 mart | 통과 | 문서의 조회 명령 종료 0. 17행이 손 검산 표와 일치, 합계 550,900. `fct_card_spending_monthly` 5행이 1단계와 일치 |
| AC5 재수집 | 통과 | 신규 0행, `build` `PASS=65`. 아래 멱등성 표 |
| AC6 샘플, 개인 규칙 없음 | 통과 | "개인 분류 규칙 파일 없음", 신규 85행, `PASS=64 WARN=1 ERROR=0 SKIP=0`(경고 `Got 2 results`). mart 23행이 손 검산 표와 일치, 합계 3,239,400. 규칙 표 0행 |
| AC7 `unclassified` | 통과 | 종료 0, 2줄. `FAKE BOOKS` 1건 32,150원, `FAKE HOTEL` 1건 0원 "원화 금액 없음 1건" 순서. 승인번호 82종과 `0000-` 는 0건. AC6의 `build` 출력과 로그 파일에 `FAKE BOOKS` 0건 (`FAKE HOTEL` 은 2건, 문서가 허용한 unit test 입력) |
| AC8 개인 규칙 2개 추가 | 통과 | 거래 신규 0행, 규칙 2개, `PASS=65 WARN=0`. mart 21행, 11월 문화·여가 76,450, 12월 여행 200,000에 미환산 1. 월별 합계 불변. `unclassified` 는 "미분류 거래 없음", 종료 0 |
| AC9 규칙 파일 삭제 | 통과 | 규칙 0행, mart 23행이 AC6 기대값과 일치, `PASS=64 WARN=1` |
| AC10 규칙 없는 `fake_a`~`fake_c` | 통과 | `PASS=64 WARN=1`. mart 11행. 미분류 13건(fake_a 2, fake_b 4, fake_c 7), 146,400원. 합계 550,900. 2월 fake_a 쇼핑 −50,000, 여행 행 없음 |
| AC11 줄 순서 뒤집기, CP949 | 통과 | 두 새 DB 모두 `PASS=65 WARN=0 ERROR=0 SKIP=0`, 규칙 9행, 두 mart가 AC4와 일치. 두 사본 모두 원본과 바이트가 다름을 확인 |
| AC12 잘못된 규칙 9가지 | 통과 | 9건 모두 종료 1, raw 두 표의 행 수(32, 9)와 내용 다이제스트 불변. 심은 값 0건, 트레이스백 없음. 아래 표 |
| AC13 잘못된 거래 + 바뀐 규칙 | 통과 | 종료 1, `fake_c/2026-03.csv: 2행 날짜 - 날짜 형식이 매핑과 다름`. 두 표 불변. 대조: 바뀐 규칙만 DB 사본에 넣으면 규칙 10행 |
| AC14 unit test | 통과 (**문서의 대체 방법으로 확인**) | 전체 `build` 에서 `unit_category_rule_precedence`, `unit_refund_follows_original_purchase` 모두 PASS. 문서의 `--select` 명령은 아무것도 실행하지 않는다(아래 "문서와 다른 점" 1) |
| AC15 모르는 카테고리 시드 | 통과 | `transform` 사본에서 `음식점,외식` 을 모르는 값으로 바꿈. 종료 1, `PASS=62 WARN=0 ERROR=3 SKIP=0`. `relationships_` 테스트 3개 실패(staging 1건, intermediate 2건, 카테고리 mart 1건) |
| AC16 dbt docs | 통과 | `docs generate` 종료 0. 세 파일 생성. `catalog.json` 모델 5, 시드 2, source 2. `가짜커피`, `김가짜`, `00000007` 은 세 파일 모두 0건. `send_anonymous_usage_stats` 는 `false`. 추가 확인: 모델·시드·source와 그 열에서 description 누락 0건 |
| AC17 문자열, 스키마, 타입 | 통과 | 아래 |
| AC18 원본 불변, git | 통과 | `tests/fixtures` 와 `data/` 파일 21개(data 6개)의 SHA-256 전후 동일. 실행 전후 `git status`, `git diff`, `HEAD` 동일. 추적되는 `data/` 파일은 `.gitkeep` 2개뿐. `*.duckdb`, `.env`, `transform/target/` 0건 |

### AC17 상세

- 스키마는 `intermediate`, `marts`, `raw`, `seeds`, `staging` 뿐. `main_seeds`, `main_intermediate` 없음.
- VARCHAR 컬럼 42개를 모두 검색. `김가짜`, `000-00-00000`, `987654` 0건. `0000-1111-2222-3333` 은 `raw.card_transactions.card_label` 15건뿐.
- staging 카드명에 `가짜카드 ****`, 식당은 `가짜식당 ****`.
- marts의 문자열 컬럼은 `_source`, `category` 뿐.
- 표 9개의 컬럼 이름과 타입이 1·2단계 정의 표와 불일치 0건.

## 필수 시나리오

| 시나리오 | 결과 | 근거 |
| --- | --- | --- |
| 1. 재수집 멱등성 | 통과 | AC5. 아래 표 |
| 2. 잘못된 형식 파일 | 통과 | AC12, AC13 |
| 3. `dbt build` 전체 테스트 | 통과 | AC3. `PASS=65 WARN=0 ERROR=0 SKIP=0` |
| 4. Dagster 잡 end-to-end | 해당 없음 | 2단계에는 잡이 없다. 3단계에서 만든다 |

### 멱등성 실측

| 시점 | 신규 행 | raw 거래 | raw 규칙 | staging | intermediate | mart (월별 / 카테고리) |
| --- | --- | --- | --- | --- | --- | --- |
| 1회차 | 32 | 32 | 9 | 24 | 24 | 5 / 17 |
| 2회차 | 0 | 32 | 9 | 24 | 24 | 5 / 17 |

`_loaded_at` 을 포함한 raw 두 표의 다이제스트와 `_loaded_at` 값이 그대로이고, 두 mart의 값도 AC4와 같다.

### 잘못된 규칙 결과

각 입력에 새 거래 파일 `card/fake_c/2026-03.csv` 를 함께 넣었다. 대조로 그 거래 파일만 DB 사본에 넣으면 종료 0, 33행이다. 모든 경우 표준 출력은 비어 있고 표준 오류 끝에 "수집 실패. 아무것도 적재하지 않았습니다."가 붙는다.

| 번호 | 입력 | 표준 오류 메시지 |
| --- | --- | --- |
| 1 | 모르는 카테고리 | `category_rules/card.csv: 2행 category - 카테고리 목록에 없음` + 쓸 수 있는 카테고리 12개 |
| 2 | 카테고리 `미분류` | 1번과 같음 |
| 3 | 겹치는 `contains` | `category_rules/card.csv: 3행 pattern - 2행과 겹침 (대소문자와 공백은 구별하지 않음)` |
| 4 | 모르는 `match_type` | `category_rules/card.csv: 2행 match_type - exact, contains, industry 중 하나여야 함` |
| 5 | 빈 `pattern` | `category_rules/card.csv: 2행 pattern - 비어 있음` |
| 6 | `contains,****` | `category_rules/card.csv: 2행 pattern - contains에는 글자나 숫자가 2자 이상 있어야 함` |
| 7 | 번호가 든 `exact` | `category_rules/card.csv: 2행 pattern - 가려지는 번호가 있어 일치할 수 없음. 번호 대신 목록에 보이는 ****를 써야 함` |
| 8 | 헤더 없음 | `category_rules/card.csv: 첫 줄은 match_type,pattern,category 이어야 함` |
| 9 | 다른 파일 이름 | `category_rules 폴더의 이름순 1번째 항목: card.csv 파일만 둘 수 있음` |

## 실패 재현 절차

실패한 완료 기준과 필수 시나리오가 없다.

## 문서와 다른 점 (AC 실패 아님)

1. **AC14의 선택 명령이 거짓 통과를 낸다.** 임시 DB에 수집한 뒤 `uv run dbt build --project-dir transform --profiles-dir transform --select "resource_type:unit_test"` 를 실행하면 `Nothing to do` 경고만 내고 **종료 코드 0**이다. `dbt build --resource-type unit_test` 도 같다. 종료 코드만 보면 통과로 오인한다. `uv run dbt test --select test_type:unit --project-dir transform --profiles-dir transform` 은 `PASS=2 TOTAL=2` 였다. AC14의 명령을 이것으로 바꾸기를 권한다.
2. **"dbt docs" 절의 경로 설명.** 문서는 시드의 `root_path` 에 저장소 절대 경로(사용자 이름 포함)가 manifest에 기록된다고 적었다. 문서의 명령(`--project-dir transform`)으로 실행한 결과 `root_path` 는 상대 경로 `transform` 이고 `index.html`, `catalog.json`, `manifest.json` 에 저장소 경로와 홈 경로가 0건이었다. 절대 경로를 인자로 준 실행은 확인하지 않았다.

## 직접 실행하지 않은 부분

아래는 AC 항목이 아니며 AC1의 pytest 통과에 기대거나 확인하지 않았다.

- Python과 SQL의 비교용 문자열이 같은지(V3), 규칙 교체만 실패했을 때의 안내, AC12 밖의 규칙 파일 검사 사례는 pytest로만 확인했다.
- unit test의 입력 사례를 설계 문서의 표와 한 줄씩 대조하지 않았다.
- V5(docs 페이지의 외부 요청, 브라우저 확인)는 다시 확인하지 않았다. `docs serve` 는 실행하지 않았다.

## 특이사항

1. 이 보고서를 커밋할 때 `README.md` 의 "문서" 표에 링크를 넣고 "현재 상태"를 고쳐야 한다(`CLAUDE.md` 의 README 현행화 규칙). QA 권한 밖이라 수정하지 않았다.
2. 저장소의 `transform/target`, `transform/logs` 는 QA 전부터 있었고 실행 중 새로 쓰인 파일이 없다.

## 실행 환경 메모

- 임시 DB, 검사 스크립트, 출력: 스크래치패드의 `qa_s2/`
- `data/` 에는 쓰지 않았다. 해시 비교를 위해 바이트만 읽었고 내용을 열지 않았다. git 상태를 바꾸는 명령은 실행하지 않았다.
