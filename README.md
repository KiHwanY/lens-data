# Lens

흩어진 내 생활 데이터(지출, 운동, 독서, 날씨 등)를 모아 매주 자동 리포트를 만드는 개인 데이터 플랫폼입니다. 데이터는 로컬에만 둡니다.

## 현재 상태

| 단계 | 내용 | 상태 | 설계 | QA |
| --- | --- | --- | --- | --- |
| 0 | 기반 | 완료 | [stage-0](docs/stages/stage-0.md) | [보고서](docs/qa/stage-0-report.md) |
| 1 | 첫 파이프라인(지출) | 완료 | [stage-1](docs/stages/stage-1.md) | [보고서](docs/qa/stage-1-report.md) |
| 2 | dbt 본격화(카테고리) | 완료 | [stage-2](docs/stages/stage-2.md) | [보고서](docs/qa/stage-2-report.md) |
| 3 | 오케스트레이션 | 완료 | [stage-3](docs/stages/stage-3.md) | [보고서](docs/qa/stage-3-report.md) |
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

### 자동으로 실행하기

Dagster를 켜 두면 카드 파일이나 분류 규칙이 바뀌었을 때, 그리고 매주 월요일 08:00(한국 시간)에 위의 두 명령과 같은 일을 합니다.

처음 한 번만 설정합니다.

```bash
mkdir -p data/dagster && ln -s ../../dagster.yaml data/dagster/dagster.yaml && printf '\nDAGSTER_HOME=%s\n' "$PWD/data/dagster" >> .env
```

실패 알림을 받으려면 처음에 권한이 필요할 수 있습니다. 아래를 실행해 알림이 뜨는지 확인합니다.

```bash
/usr/bin/osascript -e 'display notification "알림 시험입니다." with title "Lens"'
```

뜨지 않으면 **스크립트 편집기** 앱에서 `display notification "알림 시험입니다." with title "Lens"` 를 한 번 실행해 알림을 허용합니다. 묻지 않으면 시스템 설정 → 알림 → 스크립트 편집기에서 켭니다. 명령은 권한이 없어도 성공으로 끝나므로 화면으로 확인해야 합니다.

켤 때마다 실행합니다. 화면은 `http://localhost:3000` 이고 Ctrl+C로 끕니다.

```bash
uv run dagster dev
```

- 처음 켤 때는 1분쯤 다른 터미널에서 `dagster` 명령을 실행하지 않습니다. 기록 저장소를 만드는 중에 함께 열면 저장소가 망가질 수 있습니다.
- **켜면 바로 수집이 시작됩니다.** `data/raw/card/` 에 파일이 있으면 1~2분 안에 처음 한 번 실행합니다.
- 파일을 넣으면 복사가 끝난 것을 확인하고 1~2분 뒤 한 번 실행합니다.
- 월요일 08:00에 꺼져 있었다면 다시 켰을 때 한 번 실행합니다.
- 꺼져 있는 동안에는 자동 실행도 알림도 없습니다.
- 카드사 매핑(`ingestion/cards/`)을 추가하거나 고쳐도 자동으로 실행합니다. 이미 수집한 파일의 매핑을 고쳤다면 DB를 지우라는 오류로 실패합니다. 이때는 DB를 지운 뒤 Jobs의 `card_refresh` 를 한 번 실행합니다.
- 시드, 모델, 파이썬 코드를 고쳤다면 Dagster를 껐다 켠 뒤 Jobs의 `card_refresh` 를 한 번 실행합니다.
- 큰 파일은 다른 곳에 받은 뒤 `data/raw/` 로 옮깁니다. 주간 실행과 수동 실행은 복사가 끝나기를 기다리지 않습니다.

실패하면 Mac에 "카드 데이터 갱신에 실패했습니다" 알림이 뜹니다. 화면의 Runs에서 실패한 실행을 열어 원인을 봅니다.

| 원인 | 할 일 |
| --- | --- |
| 파일, 폴더, 매핑, 분류 규칙 오류 | 고치면 1~2분 뒤 자동으로 다시 실행됩니다 |
| `DB를 열 수 없음` | 1분 간격으로 3번 더 시도한 뒤의 실패입니다. DB를 연 프로그램을 닫고 Jobs의 `card_refresh` 를 다시 실행합니다 |
| `dbt build 실패` | 실패한 check를 봅니다. 고친 뒤 `card_refresh` 를 다시 실행합니다 |

알림은 macOS의 "스크립트 편집기" 이름으로 처리됩니다. 알림을 누르면 스크립트 편집기가 열리는데, 원인은 거기에 없으니 닫고 Dagster 화면을 봅니다.

화면 없이 한 번만 실행하려면 아래를 씁니다.

```bash
uv run dagster job execute -m orchestration.definitions -j card_refresh
```

실행 기록은 `data/dagster/` 에 있습니다. 가맹점명과 금액은 없지만 카드사, 파일 이름, 폴더 경로가 있으므로 공유하지 않습니다. 실패했을 때의 터미널 출력과 `transform/target/` 의 `dbt.log` 에는 가맹점명이나 금액이 섞일 수 있으니 공유하거나 AI 도구에 붙여 넣지 않습니다. 실행할 때마다 `transform/target/` 에 폴더가 하나씩 쌓입니다. Dagster를 끈 뒤 아래로 비웁니다.

```bash
uv run dbt clean --project-dir transform --profiles-dir transform
```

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
| [docs/stages/stage-3.md](docs/stages/stage-3.md) | 3단계 설계: 파일 감지, 주간 실행, 실패 알림 |
| [docs/qa/stage-0-report.md](docs/qa/stage-0-report.md) | 0단계 완료 기준 검증 결과 |
| [docs/qa/stage-1-report.md](docs/qa/stage-1-report.md) | 1단계 완료 기준 검증 결과 |
| [docs/qa/stage-2-report.md](docs/qa/stage-2-report.md) | 2단계 완료 기준 검증 결과 |
| [docs/qa/stage-3-report.md](docs/qa/stage-3-report.md) | 3단계 완료 기준 검증 결과 |
| [WORK_LOG.md](WORK_LOG.md) | 작업 이력 |
| [.claude/agents/architect.md](.claude/agents/architect.md) | 설계 담당 에이전트 지침 |
| [.claude/agents/reviewer.md](.claude/agents/reviewer.md) | 검수 담당 에이전트 지침 |
| [.claude/agents/qa.md](.claude/agents/qa.md) | 검증 담당 에이전트 지침 |
