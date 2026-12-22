# Lens

흩어진 내 생활 데이터(지출, 운동, 독서, 날씨 등)를 모아 매주 자동 리포트를 만드는 개인 데이터 플랫폼입니다. 데이터는 로컬에만 둡니다.

## 현재 상태

| 단계 | 내용 | 상태 | 설계 | QA |
| --- | --- | --- | --- | --- |
| 0 | 기반 | 완료 | [stage-0](docs/stages/stage-0.md) | [보고서](docs/qa/stage-0-report.md) |
| 1 | 첫 파이프라인(지출) | 완료 | [stage-1](docs/stages/stage-1.md) | [보고서](docs/qa/stage-1-report.md) |
| 2 | dbt 본격화(카테고리) | 완료 | [stage-2](docs/stages/stage-2.md) | [보고서](docs/qa/stage-2-report.md) |
| 3 | 오케스트레이션 | 예정 | - | - |
| 4 | 소스 확장 | 예정 | - | - |
| 5 | 리포트 | 예정 | - | - |
| 6 | 품질·운영 | 예정 | - | - |

## 시작하기

[uv](https://docs.astral.sh/uv/)가 필요합니다. 모든 명령은 저장소 루트에서 실행합니다.

```bash
uv sync
```

카드 지출을 수집하고 월별, 카테고리별로 집계합니다.

1. 카드사 매핑을 `ingestion/cards/<카드사>.toml` 에 둡니다. 형식은 [1단계 설계](docs/stages/stage-1.md)의 "카드사 매핑"을 봅니다. 아직 등록된 실제 카드사는 없습니다. `sample_card.toml` 은 지어낸 양식이며 복사해서 고치는 예시입니다.
2. 승인(이용) 내역 CSV를 `data/raw/card/<카드사>/2026-01.csv` 형식의 이름으로 넣습니다.
3. 수집한 뒤 모델을 만듭니다.

```bash
uv run python -m ingestion card
```

```bash
uv run dbt build --project-dir transform --profiles-dir transform
```

결과는 `data/warehouse/lens.duckdb` 의 `marts.fct_card_spending_monthly`(월별)와 `marts.fct_card_spending_by_category_monthly`(월별 카테고리별)에 있습니다. `dbt build` 가 오류 없이 끝났을 때만 결과를 믿습니다. 매핑을 고쳤다면 이 DB 파일을 지우고 다시 실행합니다. 원본은 `data/raw/` 에 그대로 있어 같은 결과를 다시 만들 수 있습니다.

### 카테고리 분류하기

카드사가 준 업종은 [card_industry_rules.csv](transform/seeds/card_industry_rules.csv)로 분류합니다. 맞는 규칙이 없으면 `미분류` 로 남고 `dbt build` 가 경고합니다. 미분류 가맹점은 아래 명령으로 봅니다.

```bash
uv run python -m ingestion unclassified
```

**이 명령은 가맹점명을 화면에 보여줍니다.** 직접 실행하고, 출력을 저장소에 저장하거나 AI 도구에 붙여 넣지 않습니다. AI 에이전트에게 실제 DB로 실행시키면 가맹점명이 외부로 전송됩니다.

내 규칙은 `data/raw/category_rules/card.csv` 에 적습니다. 파일은 없어도 됩니다.

```csv
match_type,pattern,category
exact,FAKE HOTEL,여행
contains,가짜커피,카페·간식
industry,서점,교육
```

- `exact` 는 가맹점명 전체, `contains` 는 가맹점명 일부, `industry` 는 카드사 업종과 비교합니다. 대소문자, 공백, 전각 문자는 구별하지 않습니다.
- 위에서부터 `exact`, `contains`(긴 것 먼저), `industry`, 공용 업종 규칙 순으로 적용합니다.
- 쉼표가 든 이름은 큰따옴표로 감쌉니다. 예: `exact,"가짜,상점",쇼핑`
- 쓸 수 있는 카테고리는 [card_categories.csv](transform/seeds/card_categories.csv)에 있습니다.
- 규칙을 고친 뒤에는 위의 두 명령(수집, `dbt build`)을 모두 다시 실행합니다. 지난달 분류도 새 규칙으로 바뀝니다.
- 가맹점명은 소비 습관이 드러나므로 이 파일은 git에 올라가지 않습니다. **백업은 직접 해야 합니다.**

### 모델 문서 보기

```bash
uv run dbt docs generate --project-dir transform --profiles-dir transform
```

```bash
uv run dbt docs serve --project-dir transform --profiles-dir transform
```

생성물(`transform/target/`)에는 실행 방법에 따라 저장소의 절대 경로가 들어갈 수 있으므로 공유하지 않습니다.

### 가짜 데이터로 시험하기

가상 카드 `sample_card` 의 석 달 치 거래가 준비되어 있습니다. 아래로 원본 폴더에 넣은 뒤 위의 두 명령을 실행합니다.

```bash
mkdir -p data/raw/card && cp -Rn tests/fixtures/sample/card/sample_card data/raw/card/
```

기대 결과는 2026년 10월 1,800,350원, 11월 1,150,050원, 12월 289,000원(원화 금액이 없는 해외 거래 1건 제외)입니다. 업종이 `해외` 인 거래 2건은 규칙이 없어 `미분류` 경고가 나옵니다.

**실제 카드를 넣기 전에** `data/raw/card/sample_card/` 와 `data/warehouse/lens.duckdb` 를 지웁니다. 남겨 두면 가짜 지출이 실제 지출과 함께 집계됩니다.

### 테스트

```bash
uv run pytest
```

## 문서

| 문서 | 내용 |
| --- | --- |
| [CLAUDE.md](CLAUDE.md) | 작업 방식, 데이터·개인정보 규칙, 자주 쓰는 명령 |
| [docs/architecture.md](docs/architecture.md) | 전체 데이터 흐름, 계층별 책임, 로드맵 |
| [docs/decisions/001-tooling.md](docs/decisions/001-tooling.md) | 도구 버전, 호환성, 선택 근거 |
| [docs/stages/stage-0.md](docs/stages/stage-0.md) | 0단계 설계: 프로젝트 기반 |
| [docs/stages/stage-1.md](docs/stages/stage-1.md) | 1단계 설계: 카드 CSV에서 월별 지출까지 |
| [docs/stages/stage-2.md](docs/stages/stage-2.md) | 2단계 설계: 카테고리 분류와 월별 집계 |
| [docs/qa/stage-0-report.md](docs/qa/stage-0-report.md) | 0단계 완료 기준 검증 결과 |
| [docs/qa/stage-1-report.md](docs/qa/stage-1-report.md) | 1단계 완료 기준 검증 결과 |
| [docs/qa/stage-2-report.md](docs/qa/stage-2-report.md) | 2단계 완료 기준 검증 결과 |
| [WORK_LOG.md](WORK_LOG.md) | 작업 이력 |
| [.claude/agents/architect.md](.claude/agents/architect.md) | 설계 담당 에이전트 지침 |
| [.claude/agents/reviewer.md](.claude/agents/reviewer.md) | 검수 담당 에이전트 지침 |
| [.claude/agents/qa.md](.claude/agents/qa.md) | 검증 담당 에이전트 지침 |
