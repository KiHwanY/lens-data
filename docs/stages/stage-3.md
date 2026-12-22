# Stage 3. 오케스트레이션

> 상태: 완료 (2026-12-22). QA 결과: `docs/qa/stage-3-report.md`. 열린 질문 1~3은 모두 추천안 (가)로 정했다.
> 버전과 도구 근거: `docs/decisions/001-tooling.md`. 외부 링크는 모두 2026-12-22에 확인했다.
> 표기: **[문서]** 공식 문서에서 읽음 / **[소스]** `.venv` 의 dagster 1.13.35, dagster-dbt 0.29.35 코드에서 읽음 / **[미확인]** 구현하면서 실행으로 확인 (V 항목)
> 이 설계는 코드를 읽어서 만들었다. 실제로 실행해 확인한 내용은 "구현 중 확인할 것"의 결과 열에 적었다. [소스] 표기도 실제 동작을 보장하지 않으며, 중요한 것은 V 항목과 완료 기준에서 다시 확인한다.

## 목표

카드 파일을 넣거나 월요일이 되면 수집과 `dbt build` 가 저절로 실행되고, 실패하면 내 Mac에 알림이 뜬다.

## 범위 / 범위 밖

- 범위: 수집과 dbt를 Dagster asset으로 감싸기, 잡 1개, 파일 센서, 주간 스케줄, 실패 알림, Dagster 저장소의 위치와 개인정보
- 범위 밖: 다른 소스(4단계), 리포트 생성(5단계), 신선도와 이상치(6단계), 이메일·메신저 알림, 원격 접속
- 바뀌지 않는 것: 수집과 모델의 로직, 테이블, 금액. `python -m ingestion card` 와 `dbt build` 는 지금처럼 따로 쓸 수 있다.
- 새 의존성은 없다. 필요한 패키지는 0단계에서 모두 설치했다.

## 설계

### 핵심 결정

| 번호 | 결정 | 이유 | 버린 안 |
| --- | --- | --- | --- |
| D1 | 수집 asset 1묶음(표 2개)과 dbt asset 1묶음(`dbt build` 1회)을 **잡 하나**로 실행한다 | 사람이 치던 두 명령과 같은 순서, 같은 결과다 | 모델마다 따로 실행: dbt를 여러 번 띄우고 DB를 번갈아 잠근다 |
| D2 | dbt 테스트는 asset check로 보인다. error 테스트는 실행을 실패시키고 warn 테스트는 경고만 남긴다 | dagster-dbt의 기본 동작이고 2단계의 심각도와 같다 | 테스트를 따로 실행 |
| D3 | 실행은 **한 번에 하나**. 자동 재시도는 DB가 잠겨 있을 때만 한다 | DuckDB 파일은 한 프로세스만 쓸 수 있다. 잘못된 파일은 다시 해도 실패한다 | 실행 전체 재시도 |
| D4 | 센서는 파일의 이름, 크기, 수정 시각으로 만든 **해시 하나**를 기억한다. 60초 간격으로 두 번 같을 때만 실행한다 | 파일을 열지 않고, 이름을 남기지 않으며, 복사 중인 파일을 피한다 | 파일마다 `run_key`, 파일 이름 목록 저장 |
| D5 | 잘못된 파일로 실패하면 **파일이 바뀔 때까지 다시 실행하지 않는다** | 1분마다 실패하고 알림이 쌓이는 것을 막는다 | 성공할 때까지 반복 |
| D6 | 매주 월요일 08:00 KST. 꺼져 있던 동안 놓친 것은 다시 켰을 때 **한 번만** 실행한다 | 노트북은 항상 켜져 있지 않다. 한 번이면 최신이 된다 | 놓친 횟수만큼 실행 |
| D7 | 알림은 macOS 알림 센터에 **고정된 문구**로 보낸다 | 외부로 나가는 것이 없고, 값이 섞일 길이 없다 | Slack, 이메일 |
| D8 | `DAGSTER_HOME` 은 `data/dagster/`. 실행 출력(compute log)은 저장하지 않는다 | `data/` 는 이미 git에서 제외되어 있다. 출력에는 값이 섞일 수 있다 | 홈 폴더 아래, 출력 저장 |
| D9 | 상시 실행(launchd)은 문서로만 안내하고 사용자가 고른다 | 사용자의 컴퓨터 설정을 바꾸는 일이다 | 설치 스크립트로 자동 등록 |

### 데이터 흐름

```
data/raw/card/**, data/raw/category_rules/card.csv
   │  (센서: 변경 감지 / 스케줄: 월 08:00 KST / 수동)
   ▼
card_refresh 잡
   ├─ 1. 수집: ingestion.card.ingest_cards()  → raw 표 2개
   └─ 2. dbt build (1이 성공했을 때만)        → seeds → staging → intermediate → marts
   │
   └─ 실패 → 알림 센서 → macOS 알림
```

원본 파일은 읽기만 한다. 중복 판별 키(`_source_file_hash`, `_source_row_number`), KST 변환, 정수 금액, 마스킹 위치는 모두 1·2단계 그대로다. 같은 잡을 몇 번 실행해도 새 행이 생기지 않는다.

### 테이블·컬럼 정의

DuckDB 표와 컬럼은 추가하거나 바꾸지 않는다. `_source` 와 `_loaded_at` 도 기존 정의를 따른다. 새로 저장되는 것은 Dagster 자체 저장소(SQLite)의 아래 값뿐이다.

| 저장되는 것 | 내용 |
| --- | --- |
| 수집 asset의 메타데이터 | 정수 7개: 파일 수, 신규 행, 미환산 건수, 사라진 파일 수, 모르는 폴더 수, 주의가 필요한 줄 수, 개인 규칙 수(파일이 없으면 0) |
| dbt asset의 메타데이터 | dagster-dbt 기본값: 컬럼 이름, 실행 시간, 상태, 실패 행 **수** |
| 센서 커서 | JSON 1개: `candidate`(직전에 본 해시), `requested`(마지막으로 실행을 요청한 해시) |

`.fetch_row_counts()` 와 `.fetch_column_metadata()` 는 부르지 않는다. DB를 한 번 더 열어야 하고 쓸 곳이 없다.

### Dagster asset 의존 그래프

```
raw/card_transactions ──────────────→ staging/stg_card__transactions ─┐
raw/card_category_rules ─┐                                            ├→ intermediate/int_card__transactions_categorized
seeds/card_industry_rules┴→ staging/stg_card__category_rules ─────────┘        ├→ marts/fct_card_spending_monthly
seeds/card_categories (dbt 테스트가 참조)                                      └→ marts/fct_card_spending_by_category_monthly
```

- asset은 9개다: raw 2, seed 2, 모델 5. dbt source의 key가 `raw/<표>` 이므로 수집 asset을 같은 key로 만들면 저절로 이어진다 **[문서: [dbt 연동](https://dagster.io/docs/integrations/libraries/dbt/reference), 소스]**.
- `unclassified` 는 asset으로 만들지 않는다. 출력에 가맹점명이 있다.

#### 코드 배치

| 파일 | 내용 |
| --- | --- |
| `orchestration/assets.py` | 수집 asset, dbt asset |
| `orchestration/automation.py` | 잡 `card_refresh`, 센서 `card_files_changed`, 스케줄 `weekly_card_refresh` |
| `orchestration/alerts.py` | 센서 `notify_on_failure`, macOS 알림 함수 |
| `orchestration/definitions.py` | 위의 것을 모은 `Definitions` |
| `dagster.yaml` (저장소 루트) | 아래 인스턴스 설정 |
| `pyproject.toml` | `[tool.dagster]` 에 `module_name = "orchestration.definitions"` |

#### 수집 asset

`ingest_cards(card.DEFAULT_RAW_DIR, card.DEFAULT_MAPPING_DIR)` 를 직접 부른다. 명령을 하위 프로세스로 실행하지 않는다. 경로는 실행 설정(run config)으로 받지 않는다. 설정은 저장소에 남기 때문이다. 테스트는 이 두 상수를 바꿔 끼운다.

| 결과 | 처리 | 재시도 | dbt |
| --- | --- | --- | --- |
| 성공 | 표 2개를 materialize, 메타데이터 기록 | - | 실행 |
| `IngestError` (잘못된 파일, 파일 0개 등) | 메시지를 담아 실패 | 안 함 | 건너뜀 |
| `DatabaseBusyError` (**신규**) | 실패 | 60초 뒤, 최대 3회 | 건너뜀 |
| `PartialIngestError` (거래만 적재됨) | 실패 | 60초 뒤, 최대 3회. 다시 실행하면 맞춰진다 | 건너뜀 |
| 그 밖의 예외 | 예외 종류와 `모듈:줄` 만 담아 실패 | 안 함 | 건너뜀 |

- 지금은 DB 잠금과 잘못된 파일이 모두 `IngestError` 라 구별할 수 없다. "DB를 열 수 없음"에만 `IngestError` 의 하위 클래스 `DatabaseBusyError` 를 쓴다. 메시지와 종료 코드가 같아 명령의 동작은 바뀌지 않는다.
- 구현: asset에 `RetryPolicy(max_retries=3, delay=60)` 를 두고, 재시도하지 않을 실패는 `Failure(..., allow_retries=False)` 로 알린다 **[소스: `definitions/events.py`]**.
- 예외는 모두 `from None` 으로 다시 던진다. Dagster는 원인 예외의 메시지까지 저장하지만 `from None` 이면 저장하지 않는다 **[소스]** (V6).
- `IngestError` 의 메시지는 그대로 저장한다. 1단계에서 값을 넣지 않기로 한 메시지이고, 무엇을 고칠지 알려면 필요하다. `fake_a/2026-01.csv` 같은 카드사 폴더와 파일 이름은 들어간다.

#### dbt asset

`@dbt_assets` 하나가 `dbt build` 를 한 번 실행한다.

- **DB 경로**: dagster-dbt는 dbt를 `transform/` 에서 실행한다 **[소스: `resource.py`]**. 지금의 기본 상대 경로는 거기서 깨진다. 실행 직전에 `LENS_DUCKDB_PATH` 를 `ingestion.warehouse.warehouse_path()` 의 절대 경로로 정해, 수집과 dbt가 반드시 같은 파일을 쓰게 한다.
- **실패 처리**: 기본 예외에는 dbt의 오류 메시지 전체와 로그의 절대 경로가 들어간다 **[소스]**. DuckDB의 변환 오류에는 값이 실릴 수 있으므로 `raise_on_error=False` 로 실행하고, 실패하면 "dbt build 실패. 실패한 check를 보거나 `transform/target/<폴더>/dbt.log` 를 확인"이라고만 알린다. 재시도는 하지 않는다.
- **manifest**: asset 정의에 `transform/target/manifest.json` 이 필요하다. 정의를 읽을 때마다 다시 만든다(약 3초). 있는 파일을 그대로 쓰면 새 clone에서는 없고, 모델이나 테스트를 고친 뒤에는 옛 check 목록이 남는다.
- **`--no-partial-parse`**: 저장소 루트에서 수동으로 실행한 dbt의 캐시에는 루트 기준의 시드 경로가 있어, `transform/` 에서 실행하는 Dagster가 시드를 찾지 못한다(검수에서 재현). 캐시를 쓰지 않는다.

  `DBT_TARGET_PATH` 가 있으면 `DbtProject(target_path=…)` 에도 넘긴다. `DbtProject` 는 이 변수를 스스로 읽지 않는다 **[소스]**. 테스트가 사용자의 `transform/target` 을 건드리지 않게 하기 위해서다.
- **check 56개**: 데이터 테스트 56개가 check가 된다. 부모가 둘인 단독 테스트 3개(`assert_categorized_matches_staging`, `assert_category_total_matches_monthly`, `assert_monthly_total_matches_staging`)는 기본으로는 check가 되지 않으므로 `config.meta.dagster.ref` 로 붙일 모델을 적는다 **[문서, 소스]** (V2).
- unit test 2개는 `dbt build` 안에서 함께 실행된다. check로 보이지는 않지만 실패하면 dbt가 실패하므로 잡도 실패한다 (V2).

### 동시 실행과 DuckDB 잠금

DuckDB는 한 프로세스만 읽고 쓰거나, 여러 프로세스가 읽기만 할 수 있다 **[문서: [동시성](https://duckdb.org/docs/2.0/connect/concurrency)]**.

| 겹치는 경우 | 결과 |
| --- | --- |
| 센서 실행과 스케줄 실행 | 대기열이 하나씩 실행한다. 나중 것은 신규 0행으로 끝난다 |
| 잡이 도는 중에 수동 명령 | 수동 명령이 "DB를 열 수 없음"으로 실패한다. 데이터는 그대로다. 잠시 뒤 다시 실행한다 |
| 사용자가 DB를 열어 둔 채 잡 시작 | 수집이 1분 간격으로 3번 더 시도하고, 그래도 안 되면 실패하고 알린다 |
| 수집과 dbt 사이에 사용자가 DB를 엶 | dbt가 실패하고 알린다. raw는 이미 맞으므로 다시 실행하면 된다 |

`dagster job execute` 는 대기열을 거치지 않는다 **[소스: `_cli/job.py`]**. 이때는 DuckDB 잠금이 마지막 보호 장치다.

`dagster.yaml`:

```yaml
concurrency:
  runs:
    max_concurrent_runs: 1
run_monitoring:
  enabled: true
  max_runtime_seconds: 1800
compute_logs:
  module: dagster.core.storage.noop_compute_log_manager
  class: NoOpComputeLogManager
telemetry:
  enabled: false
nux:
  enabled: false
```

- `run_monitoring` 이 필요한 이유: 실행 중에 Mac을 끄면 그 실행이 "진행 중"으로 남을 수 있다. 자리가 하나뿐이므로 **그 뒤의 모든 실행이 막힌다.** 기본값은 꺼짐이고, 기본 실행기는 프로세스가 살아 있는지 검사하지 않으므로 시간 제한으로 푼다 **[소스: `run_monitoring.py`, `default_run_launcher.py`]**. 30분이 지나면 실패로 바뀌고 알림이 온다 (V7).
- 실행 전체 재시도(`run_retries`)는 기본값인 꺼짐으로 둔다.

설정 키의 근거: **[문서: [dagster.yaml](https://dagster.io/docs/deployment/oss/dagster-yaml)]**

### 파일 센서

`card_files_changed`, 60초 간격, 기본 켜짐.

1. `data/raw/` 바로 아래, `card/` 의 두 단계 아래까지, `category_rules/`, 매핑 폴더의 `*.toml` 을 나열한다(`.` 으로 시작하는 것 제외, 심볼릭 링크는 따라감). 이름이 틀린 파일, 빈 폴더, 없는 매핑처럼 **수집이 오류로 보는 것을 모두 포함한다.** 그래야 고쳤을 때 다시 실행된다. 예외: 파일 권한만 고치면 크기와 수정 시각이 같아 감지하지 못한다. DB를 지운 것도 감지하지 않는다. 두 경우는 수동으로 실행한다.
2. 파일은 상대 경로, 크기, 수정 시각(ns), 폴더는 이름만 모아 SHA-256 하나로 만든다. **파일 내용은 읽지 않는다.**
3. 아래 표대로 한다.

| 상태 | 동작 |
| --- | --- |
| `card/` 아래와 `data/raw/` 바로 아래에 파일이 0개 | 건너뜀 "카드 파일 없음". 규칙 파일만 있어도 같다. 잘못된 위치에 둔 파일은 실행해서 수집이 알리게 한다 |
| 해시가 `requested` 와 같음 | 건너뜀 "변경 없음" |
| 해시가 `candidate` 와 다름 | `candidate` 만 바꾸고 건너뜀 "변경 감지. 복사가 끝나기를 기다림" |
| 해시가 `candidate` 와 같고 `requested` 와 다름 | 실행 요청, `requested` 를 바꿈 |
| 나열하는 중 파일이 사라지거나 읽을 수 없음 | 건너뜀 "다음에 다시 확인". 경로가 담긴 예외를 저장하지 않는다 |

| 상황 | 결과 |
| --- | --- |
| 추가, 수정, 삭제, 이름 변경 | 1~2분 뒤 한 번 실행. 여러 파일을 한꺼번에 넣어도 한 번 |
| 거래 파일 삭제 | 실행은 되지만 raw의 거래는 지우지 않는다(1단계 정의). 사라진 파일 수에만 나타난다 |
| 규칙 파일 삭제 | 개인 규칙이 0개가 된다(2단계 정의) |
| 잘못된 파일이나 폴더, 없는 매핑 | 한 번 실패하고 한 번 알린다. 고치면 해시가 달라져 다시 실행된다 |
| DB 잠금으로 끝내 실패 | 센서는 다시 요청하지 않는다. UI나 수동 명령으로 실행하거나 다음 월요일을 기다린다 |
| Dagster가 꺼져 있던 동안의 변경 | 커서가 남아 있으므로 켠 뒤 감지한다 |
| 처음 켬, `DAGSTER_HOME` 을 지움 | 한 번 실행한다. 이미 적재했으면 신규 0행 |

- `run_key` 를 쓰지 않는다. 같은 key의 실행이 있으면 Dagster가 건너뛰므로 **[소스: `_daemon/sensor.py`]**, 규칙을 A → B → A로 되돌리면 마지막 A가 무시된다. 커서만으로 중복은 막힌다. 커서는 실행 요청과 함께 저장된다 **[소스]**.
- 시드와 모델의 변경은 감지하지 않는다. 코드를 고친 사람은 다시 켜고 수동으로 실행한다. 매핑은 새 카드를 넣을 때 파일과 함께 바뀌므로 감지한다.
- 해시의 재료에 파일 이름이 있지만 저장되는 것은 해시뿐이다.

### 스케줄

`weekly_card_refresh`: `0 8 * * 1`, `execution_timezone="Asia/Seoul"` 을 명시한다. 기본 켜짐.

- 카드 파일이 0개면 실행하지 않고 건너뛴다. 수집은 0개를 오류로 처리하므로(1단계), 그대로 두면 빈 상태에서 매주 실패 알림이 온다. 센서와 같은 검사를 쓴다.
- 파일이 그대로여도 실행한다. 센서가 놓친 변경과 지난 실패를 바로잡고, 5단계에서 이 뒤에 리포트가 붙는다.

| 월요일 08:00의 상태 | 결과 |
| --- | --- |
| 켜져 있음 | 08:00에 실행 |
| 꺼짐 또는 잠자기 | 다음에 Dagster가 돌 때 한 번 실행. 여러 주를 놓쳤어도 마지막 것만 **[소스: `_scheduler/scheduler.py`]** (V4) |
| `DAGSTER_HOME` 이 없는 임시 실행 | 이전 상태가 없어 놓친 것을 모른다 |
| 처음 켠 날 이전의 월요일 | 실행하지 않는다 |

이 따라잡기 동작을 설명한 공식 문서는 찾지 못했고, 소스와 저장소의 [토론](https://github.com/dagster-io/dagster/discussions/20078)으로만 확인했다.

### 실패 알림

`notify_on_failure` 는 `run_failure_sensor` 이며 `card_refresh` 만 본다. 기본 켜짐.

| 항목 | 내용 |
| --- | --- |
| 제목 / 본문 | `Lens` / `카드 데이터 갱신에 실패했습니다. Dagster에서 원인을 확인하세요.` |
| 방법 | `/usr/bin/osascript -e '<고정 문구>'` 를 인자 목록으로 실행. 셸을 거치지 않고 제한 시간은 10초 |
| 넣지 않는 것 | 파일 이름, 경로, 금액, 가맹점명, 오류 메시지, 실행 ID |

- 문구에 값을 하나도 끼워 넣지 않으므로 AppleScript 주입이 생길 수 없다. 나중에 값을 넣게 되면 문자열로 합치지 말고 `on run argv` 로 넘긴다.
- 알림이 실패해도(명령 없음, 시간 초과, 권한 없음) 예외 종류만 로그에 남기고 넘어간다. 잡은 이미 끝난 뒤라 결과에 영향이 없다.
- `osascript` 는 알림 권한이 없어도 종료 코드 0을 낸다. 코드로는 알 수 없으므로 README의 처음 설정에서 화면으로 확인하게 한다.
- 꺼져 있는 동안 기록된 실패는 다시 켠 뒤 알린다. 이 센서를 처음 켜기 전의 실패는 알리지 않는다 **[소스: `run_status_sensor_definition.py`]**.
- **알리지 못하는 것**: Dagster가 꺼져 있음, 코드가 깨져 정의를 읽지 못함, 센서 자체의 오류. UI에서만 보인다.
- 미분류 경고는 알리지 않는다(열린 질문 3). 실패가 아니고, UI의 check에 경고로 남는다.

### 실행 방법과 상시 실행

처음 한 번 (저장소 루트에서):

```bash
mkdir -p data/dagster
ln -s ../../dagster.yaml data/dagster/dagster.yaml
printf '\nDAGSTER_HOME=%s\n' "$PWD/data/dagster" >> .env
```

`DAGSTER_HOME` 은 절대 경로여야 하고, `.env` 는 git에서 제외되어 있다. 설정 파일을 루트에 두고 링크하는 이유는 `DAGSTER_HOME` 을 잊어도 `dagster dev` 가 루트의 `dagster.yaml` 을 읽어 통계 전송이 꺼지게 하려는 것이다 **[소스: `_cli/dev.py`]** (V5). 이때 생기는 `.tmp_dagster_home_*` 폴더는 `.gitignore` 에 추가한다.

| 방법 | 명령 | 자동 실행 | 쓰는 때 |
| --- | --- | --- | --- |
| 직접 켜기 (기본) | `uv run dagster dev` | 켜 둔 동안 | UI를 보면서. `http://localhost:3000`, Ctrl+C로 종료 |
| 상시 (선택) | `uv run dagster-daemon run` 을 launchd에 등록 | 로그인한 동안 | 창을 열어 두지 않고 |
| 한 번 | `uv run dagster job execute -m orchestration.definitions -j card_refresh` | - | 수동, 테스트 |

- 센서, 스케줄, 알림에는 daemon만 있으면 된다. webserver는 UI를 볼 때만 필요하다.
- 상시 실행 중에 UI를 보려면 `uv run dagster-webserver` 만 켠다. `dagster dev` 는 daemon을 하나 더 띄우므로 함께 쓰지 않는다.
- launchd를 고르면 README에 plist 예시와 등록·해제 명령을 적는다. 등록은 **사용자가 직접** 한다. 경로는 자리표시자로 적는다. 로그는 `data/dagster/` 아래로 보낸다.
- **외부 접속**: webserver의 기본 주소는 `127.0.0.1` 이다 **[소스]**. 로그인 기능이 없으므로 `-h` 로 바꾸지 않는다.

### 개인정보

표의 "들어감"은 설계상 허용한다는 뜻이다. "없음"은 AC10에서 확인한다.

| 저장 위치 | 가맹점명·금액 | 카드사·파일 이름 | 절대 경로 | 근거와 조치 |
| --- | --- | --- | --- | --- |
| 이벤트 로그 (`data/dagster/`) | 없음 | 수집 실패 메시지에만 | 들어감 (스택, dbt 명령) | 예외를 정리하고 `from None`. 스택에는 지역 변수가 저장되지 않는다 **[소스]** |
| 메타데이터 | 없음 | 없음 | 없음 | 개수만 기록. dbt 모델의 SQL은 설명에 들어가지만 공개된 코드다 |
| compute log (표준 출력) | 저장하지 않음 | 저장하지 않음 | 저장하지 않음 | `NoOpComputeLogManager` **[문서]** |
| 실행 설정, 태그 | 없음 | 없음 | 없음 | 실행 설정을 쓰지 않는다 |
| 센서 커서, 건너뛴 이유 | 없음 | 없음 | 없음 | 해시와 고정 문구 |
| dbt 산출물 (`transform/target/`) | 없음 | 없음 | 들어감 | 2단계 QA에서 manifest와 catalog를 확인. `dbt.log` 에는 DuckDB 오류의 값이 실릴 수 있다 |
| 터미널 출력 | dbt 오류에 섞일 수 있음 | 있을 수 있음 | 들어감 | 파일로 남기거나 공유하지 않는다. README에 적는다 |
| macOS 알림 | 없음 | 없음 | 없음 | 고정 문구 |

- 식별 정보가 있는 계층은 2단계와 같다. 원본과 raw에 있고 staging에서 가리며 marts에는 없다. Dagster에는 어느 계층의 행도 복사하지 않는다.
- **위치와 git**: `data/dagster/` 는 `.gitignore` 의 `data/` 로 이미 제외된다. dbt 산출물도 제외되어 있다. 둘 다 공유하지 않는다.
- **외부 전송**: Dagster는 사용 통계를 기본으로 보낸다. `telemetry.enabled: false` 로 끈다. 처리한 데이터와 정의 이름은 모으지 않는다고 밝힌다 **[문서: [Telemetry](https://dagster.io/docs/about/telemetry)]**. UI가 외부로 요청하는지는 [미확인]이며 V5에서 본다. dbt 통계는 이미 꺼져 있다.
- **보관**:

  | 대상 | 정책 |
  | --- | --- |
  | 센서 기록 | 건너뛴 기록은 7일 뒤 자동 삭제(기본값) **[소스]** |
  | 실행과 이벤트 기록 | 자동으로 지워지지 않는다. 개수뿐이고 한 주에 몇 건이라 그대로 둔다. 지우려면 `uv run dagster run wipe` |
  | `transform/target/` 의 실행별 폴더 | 실행할 때마다 하나씩 쌓이고 자동으로 지워지지 않는다 **[소스]**. Dagster를 끄고 `uv run dbt clean --project-dir transform --profiles-dir transform` 으로 비운다 (V8). README에 적는다 |

### 테스트와 격리

**주의**: `dagster` 명령은 실행 위치의 `.env` 를 읽고, 소스로 보면 셸 환경변수보다 `.env` 가 우선한다 (V3). ingestion과 반대다. 그래서 환경변수만 임시로 바꾸는 1·2단계의 방법으로는 **사용자의 DB를 건드릴 수 있다.**

- **qa**: `.env` 와 `data/` 를 뺀 저장소 사본에서 실행한다. 모든 기본 경로가 사본 안을 가리킨다.
- **pytest**: `dagster` 명령을 쓰지 않고 정의를 직접 부른다. `LENS_DUCKDB_PATH`, `DBT_TARGET_PATH`, `DBT_LOG_PATH` 와 원본·매핑 경로 상수를 `tmp_path` 로 바꾸고 `DagsterInstance.ephemeral()` 을 쓴다. 알림 함수는 가짜로 바꿔 실제 알림을 띄우지 않는다.

| 대상 | 시간과 daemon 없이 확인하는 방법 |
| --- | --- |
| 잡 | `execute_in_process()` 로 raw 32행, mart 합계 550,900, materialization 9개, check 56개 |
| 수집 실패 5종 | `ingest_cards` 를 예외로 바꿔 재시도 여부, dbt 미실행, 저장된 메시지 확인 |
| 센서 | `build_sensor_context(cursor=…)` 로 직접 호출. 표의 각 줄 |
| 스케줄 | `build_schedule_context(scheduled_execution_time=…)` 로 직접 호출. cron과 시간대 값 비교 |
| 알림 | `osascript` 실행 함수를 바꿔 인자가 고정 문구인지, 예외와 시간 초과를 삼키는지 확인 |

## 작업 분할

순서: T1 → T2 → T3 → T4 → T5. 각각 반나절 이내.

| 작업 | 선행 | 산출물 |
| --- | --- | --- |
| T1. 잡 | 사용자 승인 | `DatabaseBusyError`, 수집 asset, dbt asset, manifest 준비, 단독 테스트 3개의 `meta.dagster.ref`, 잡, `definitions.py`, `pyproject.toml` 설정. V1~V2 |
| T2. 인스턴스 설정과 개인정보 | T1 | `dagster.yaml`, `.gitignore`(`.tmp_dagster_home_*`), `.env.example`(`DAGSTER_HOME`), 예외 정리와 저장 내용 검사 테스트. V3, V5, V6 |
| T3. 센서와 스케줄 | T1 | `card_files_changed`, `weekly_card_refresh` 와 테스트. V4 |
| T4. 실패 알림 | T1 | `notify_on_failure` 와 테스트. V7, V9 |
| T5. 문서 | T2~T4 | V8, 이 문서의 V 결과, 아래 문서 갱신 |

T5의 문서 갱신 (같은 커밋에서):

- `README.md`: 단계 상태, 문서 표, Dagster 처음 설정과 실행 방법, 알림이 왔을 때 할 일, 정리 명령, (선택했다면) launchd 안내
- `docs/architecture.md`: "오케스트레이션" 절에 잡, 감시하는 폴더, 월요일 08:00, 놓친 실행의 처리, `DAGSTER_HOME` 위치
- `docs/decisions/001-tooling.md`: 5절의 Dagster 조치 완료, 6절에 Dagster의 dbt 실행 위치와 `.env` 우선순위의 실제 결과
- `CLAUDE.md` (사용자 확인 뒤): 명령 목록에 잡 실행 명령, "QA는 `.env` 없는 사본에서 `dagster` 를 실행한다"

### 구현 중 확인할 것

| 번호 | 확인할 것 | 실패하면 | 결과 |
| --- | --- | --- | --- |
| V1 | `-m orchestration.definitions` 와 `[tool.dagster]` 로 `job execute`, `dev`, `dagster-daemon run` 이 모두 정의를 찾음. dagster-dbt가 프로세스 안에서 준비하는 어댑터가 DB를 잠가 dbt를 막지 않음 | `-m` 을 모두 명시. 어댑터 준비를 피하는 방법을 찾음 | 통과. `job execute`, `dagster dev`, `dagster-daemon run` 이 모두 정의를 찾고 dbt가 DB를 열었음 |
| V2 | materialization 9개, check 56개. unit test가 실패하면 잡이 실패 | 실제 값으로 문서와 테스트 수정 | 통과. materialization 9개, check 56개. error 테스트가 실패하면 잡이 실패함. unit test만 실패하는 경우는 따로 실행하지 않음 |
| V3 | `.env` 와 셸 환경변수 중 무엇이 우선하는지. `dagster-daemon run` 도 `.env` 의 `DAGSTER_HOME` 을 읽는지 | README의 안내와 launchd 예시를 환경변수 방식으로 바꿈 | `dagster job execute` 에서 `.env` 가 셸보다 우선함. `dagster dev` 가 `.env` 의 `DAGSTER_HOME` 을 읽음 |
| V4 | 놓친 스케줄이 다시 켰을 때 정확히 한 번 실행됨 | 센서에 "이번 월요일 이후 실행 없음" 검사를 추가 | 통과. 시각을 바꿔 스케줄러 함수를 직접 부름. 3주를 건너뛴 뒤 새 실행 1건, 5분 뒤 0건. QA에서 daemon을 실제로 껐다 켜 1건만 실행되는 것도 확인(AC13) |
| V5 | UI를 열 때 `localhost` 외의 요청 0건(브라우저 개발자 도구). `DAGSTER_HOME` 없이 `dagster dev` 를 켜도 통계가 꺼짐 | 외부 요청이 있으면 내용을 사용자에게 알리고 UI 사용 여부를 정함 | 통과. Runs와 Lineage 화면에서 `localhost` 외의 요청 0건. `DAGSTER_HOME` 없이도 통계가 꺼짐 |
| V6 | `from None` 과 `Failure` 로 던진 예외의 원인 메시지가 저장소에 없음 | 저장되는 경로를 찾아 막음 | 통과. 원인 예외의 메시지 0건을 pytest로 고정 |
| V7 | 실행 중에 프로세스를 강제로 끝낸 실행이 제한 시간 뒤 실패로 바뀌고 다음 실행이 시작됨 (사본에서 제한 시간을 줄여 확인) | README에 UI에서 실행을 끝내는 방법을 적음 | 통과. 시각을 바꿔 감시 함수를 직접 부름. 29분에는 진행 중, 31분에는 실패. 실제 프로세스를 강제로 끝내지는 않음 |
| V8 | `dbt clean` 이 `transform/target/` 만 지우고, 그 뒤 잡이 manifest를 다시 만들어 성공 | 지울 폴더를 README에 직접 적음 | 통과. `transform/target/` 을 지우고 다음 잡이 성공 |
| V9 | `osascript` 알림이 화면에 보임. 필요한 알림 권한 (사람이 확인) | 권한 설정 방법을 README에 적음. 안 되면 다른 로컬 방법을 다시 정함 | 통과. 처음에는 명령이 성공해도 보이지 않았고, 스크립트 편집기에서 알림을 허용하는 안내를 따른 뒤 화면에 뜬 것을 사용자가 확인함. 누르면 스크립트 편집기가 열린다 |

## 완료 기준

저장소 루트에서 아래를 먼저 실행한다. 이후의 모든 명령은 사본 안에서만 동작한다.

```bash
export LENS_QA="$(mktemp -d)"
rsync -a --exclude /.git --exclude /.venv --exclude /data --exclude /.env --exclude /transform/target --exclude /transform/logs ./ "$LENS_QA/repo/"
cd "$LENS_QA/repo" && uv sync --locked
mkdir -p data/raw data/warehouse data/dagster
cp -R tests/fixtures/raw/. data/raw/
cp tests/fixtures/card_mappings/*.toml ingestion/cards/
ln -s ../../dagster.yaml data/dagster/dagster.yaml
unset LENS_DUCKDB_PATH DBT_TARGET_PATH DBT_LOG_PATH
export DAGSTER_HOME="$PWD/data/dagster"
refresh() { uv run dagster job execute -m orchestration.definitions -j card_refresh; }
```

**거짓 통과 방지**: 종료 코드 0만 보지 않는다. `refresh` 뒤에는 항상 아래로 마지막 실행의 상태와 개수를 확인한다. "새 사본"은 위의 과정을 새 폴더에서 다시 하라는 뜻이다.

```bash
uv run python -c "
from dagster import DagsterEventType as E, DagsterInstance
i = DagsterInstance.get()
r = i.get_runs(limit=1)[0]
checks = [e.dagster_event.event_specific_data for e in i.all_logs(r.run_id, of_type=E.ASSET_CHECK_EVALUATION)]
print(len(i.get_runs()), r.status.value, len(i.all_logs(r.run_id, of_type=E.ASSET_MATERIALIZATION)), len(checks), sum(not c.passed for c in checks))
"
```

출력은 `전체 실행 수, 상태, materialization 수, check 수, 통과하지 못한 check 수` 다.

| 번호 | 명령 / 입력 | 기대 결과 |
| --- | --- | --- |
| AC1 | `uv sync --locked`, `uv run ruff check .`, `uv run ruff format --check .`, `uv run mypy`, `uv run pytest` | 모두 종료 코드 0. 실패·건너뜀 0건. 테스트 수가 154개보다 많음. `uv.lock` 변경 없음 |
| AC2 | 새 사본(`transform/target` 없음)에서 `refresh` | 종료 코드 0. 확인 출력 `1 SUCCESS 9 56 0`. raw 거래 32행, 규칙 9행. 카테고리 mart 17행, 합계 550,900 |
| AC3 | 이어서 `refresh` 를 한 번 더 | `2 SUCCESS 9 56 0`. raw 32행과 9행, 두 raw 표의 `_loaded_at` 불변. mart의 값이 AC2와 같음. 수집 메타데이터의 신규 행은 0 |
| AC4 | 이어서 `uv run python -m ingestion card` 와 `uv run dbt build --project-dir transform --profiles-dir transform`. 그 뒤 `refresh` 를 한 번 더. 사본의 `.env` 에 `LENS_DUCKDB_PATH`(사본 DB의 절대 경로)를 적고 같은 순서를 반복 | 수동 명령은 종료 코드 0, 신규 0행, `PASS=65 WARN=0 ERROR=0 SKIP=0`. `refresh` 는 두 경우 모두 `SUCCESS 9 56 0`. AC2와 같은 DB 파일, 같은 값 |
| AC5 | `data/raw` 를 `tests/fixtures/sample` 의 내용으로 채운 새 사본에서 `refresh` | 종료 코드 0. `1 SUCCESS 9 56 1`. 통과하지 못한 1개는 `warn_unclassified_transactions` 이고 심각도 WARN. raw 85행, mart 23행, 합계 3,239,400 |
| AC6 | AC3의 사본에 형식이 틀린 파일을 추가하고 `refresh`: `printf '비밀가게,7777777\n' > data/raw/card/fake_a/2026-03.csv` | 종료 코드가 0이 아님. `FAILURE`, materialization 0, check 0. 재시도 0회. raw 32행과 mart 불변. 저장된 오류에 파일 이름과 이유가 있음 |
| AC7 | 그 파일을 지우고 `refresh` | `SUCCESS 9 56 0`. AC2와 같은 값 |
| AC8 | 다른 터미널에서 DB를 쓰기로 열어 둔 채 `refresh` 를 시작하고 90초 뒤 닫음 | 재시도 이벤트 1회 이상, 최종 `SUCCESS 9 56 0`. 끝까지 열어 두면 재시도 3회 뒤 실패하고 raw 불변 |
| AC9 | error 테스트가 실패하도록 시드 `card_industry_rules` 의 카테고리 하나를 모르는 값으로 바꾼 새 사본에서 `refresh` | 종료 코드가 0이 아님. `FAILURE`. relationships check 1개 이상이 통과하지 못함 |
| AC10 | 아래 "저장 내용 검사" | 심은 값 0건, 대조군 1건 이상 |
| AC11 | 새 사본에서 `uv run dagster dev` 를 켜 두고 `data/raw` 에 아무것도 바꾸지 않음. 5분 뒤 확인. 이어서 `sample_card` 폴더를 `data/raw/card/` 에 복사하고 5분 뒤 확인 | 처음 실행 1건, 복사 뒤 2건. 둘 다 `SUCCESS`. 그 뒤 5분 동안 늘지 않음. raw 117행 (32 + 85) |
| AC12 | AC11의 상태에서 AC6의 파일을 넣고 5분, 지우고 5분 | 실패 1건만 늘고 macOS 알림이 1번 뜸(사람이 확인). 지운 뒤 성공 1건. 알림 문구가 정의와 같음 |
| AC13 | 사본의 cron을 5분 뒤로 바꿔 daemon을 한 번 켰다 끄고, 그 시각이 지난 뒤 다시 켬 | 스케줄이 만든 실행이 정확히 1건, `SUCCESS` |
| AC14 | `data/raw` 가 빈 새 사본에서 daemon을 5분 켬. 스케줄 함수의 직접 호출은 pytest로 확인 | 실행 0건. 센서 기록에 "카드 파일 없음"이 1건 이상 |
| AC15 | AC11의 `dagster dev` 가 켜진 동안 `lsof -nP -iTCP -sTCP:LISTEN` | 3000 포트가 `127.0.0.1` 에만 열림. `*:3000` 0건 |
| AC16 | 전체 과정 전후에 원래 저장소의 `data/`, `tests/fixtures/`, `transform/target/` 의 SHA-256과 `git status --porcelain` 비교. 사본의 `data/raw` 도 비교 | 직접 넣고 지운 파일 말고는 변화 없음. 원래 저장소에 `.tmp_dagster_home_*` 와 `data/dagster` 변화 없음. `~/.dagster` 가 새로 생기지 않음 |

**저장 내용 검사** (AC10): AC5와 AC6을 실행한 두 사본의 `data/dagster/` 에 있는 모든 파일을 바이트로 검색한다. Dagster는 한글을 `\uXXXX` 로 저장할 수 있으므로 **한글은 원문과 이스케이프된 형태를 모두** 찾는다. 원문만 찾으면 거짓 통과가 된다. DB에는 압축된 항목도 있으므로 풀어서 한 번 더 찾는다.

| 구분 | 찾을 것 | 기대 |
| --- | --- | --- |
| 심은 값 | `FAKE BOOKS`, `가짜커피`, `김가짜`, `비밀가게`, `7777777`, `00000007`, `3239400` | 0건 |
| 대조군 | `fct_card_spending_monthly`, `2026-03.csv`(AC6), AC6 오류 메시지의 한글 단어 하나 | 각각 1건 이상 |

pytest에서는 여기에 더해, 값이 든 메시지로 예상 밖의 예외를 던졌을 때 저장된 이벤트에 그 값이 없는지 확인한다.

qa 필수 시나리오: 재수집 AC3, 잘못된 파일 AC6·AC12, dbt 전체 통과 AC2·AC4, Dagster 잡 처음부터 끝까지 AC2, 자동 실행까지 AC11.

## 리스크

| 구분 | 리스크 | 대응 |
| --- | --- | --- |
| 데이터 품질 | 복사 중인 파일을 읽음. 마지막 줄의 금액이 잘린 채로 올바르게 해석되면 **틀린 거래가 raw에 남는다** | 센서는 두 번 같을 때만 실행. 스케줄과 수동 실행에는 이 보호가 없으므로, 큰 파일은 다른 곳에 받은 뒤 옮기라고 README에 적는다. 생겼다면 DB를 지우고 다시 만든다 |
| 데이터 품질 | 수집은 성공하고 dbt가 실패해 mart가 옛 값으로 남음 | 실패 알림. 다시 실행하면 맞춰진다 |
| 데이터 품질 | 코드를 고쳤는데 자동 실행이 옛 정의를 씀 | 고친 뒤 Dagster를 다시 켠다. README에 적는다 |
| 운영 | Dagster가 꺼진 것을 모름 | 알릴 수 없다. 다시 켜면 센서와 스케줄이 따라잡는다. 데이터가 오래됐는지는 6단계에서 확인한다 |
| 운영 | 집중 모드나 알림 권한 때문에 알림을 못 봄 | UI에 실패가 남고 다음 월요일에 다시 실행된다 |
| 운영 | 알림을 띄우지 못해도 알림 센서의 기록은 성공으로 남는다 | 터미널의 경고로만 알 수 있다. 처음 설정에서 알림이 뜨는지 확인한다 |
| 운영 | 기록 저장소를 처음 만드는 중에 다른 프로세스가 함께 열면 `alembic_version` 오류로 망가짐 (QA에서 2번, 원인은 추정) | 처음 켤 때 1분쯤 다른 `dagster` 명령을 실행하지 않는다. README에 적는다 |
| 운영 | 멈춘 실행이 유일한 자리를 차지함 | 30분 제한 (V7) |
| 개인정보 | qa나 에이전트가 원래 저장소에서 `dagster` 를 실행해 실제 데이터를 수집함 | 완료 기준을 사본에서만 실행. 센서와 스케줄이 기본 켜짐이므로 `dagster dev` 만 켜도 실행된다는 것을 `CLAUDE.md` 에 적는다 |
| 개인정보 | 나중에 메타데이터나 메시지에 값을 추가함 | AC10과 같은 검사를 pytest로 고정하고 reviewer가 확인 |
| 개인정보 | UI 화면이나 `data/dagster/` 를 공유함 | 절대 경로와 카드사 이름이 있다. 공유하지 않는다고 README에 적는다 |

## 열린 질문

2026-12-22에 모두 (가)로 정했다.

1. **Dagster를 어떻게 켜 둘지**
   - (가) 필요할 때 `uv run dagster dev` 를 직접 켠다. 컴퓨터 설정이 바뀌지 않는다. 켜지 않으면 월요일 실행도 다음에 켤 때로 밀린다.
   - (나) launchd에 daemon을 등록해 로그인하면 저절로 켜지게 한다. 완전히 자동이지만 백그라운드 프로세스가 늘 돌고 1분마다 폴더를 확인한다. 등록은 직접 해야 한다.
   - 추천: **(가)로 시작**하고, 매주 자동으로 볼 리포트가 생기는 5단계에서 (나)를 다시 정한다. 코드는 같으므로 언제든 바꿀 수 있다.
2. **주간 실행 시각**
   - (가) 월요일 08:00 (나) 다른 시각
   - 추천: (가). 하루를 시작할 때 지난주가 정리되어 있다. 그때 꺼져 있으면 켠 뒤에 실행된다.
3. **미분류 거래가 있을 때도 알릴지**
   - (가) 알리지 않는다. UI의 check에서만 본다. (나) 건수 없이 "분류할 거래가 있습니다"라고 알린다.
   - 추천: (가). 새 가게는 거의 매번 생기므로 알림이 잦아져 실패 알림까지 무시하게 된다. 5단계 리포트에서 `미분류` 를 보여주는 편이 낫다.
