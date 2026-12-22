# Stage 3 QA 보고서

- 실행 일시(KST): 2026-12-22 14:13 ~ 14:46 (`date` 로 확인)
- 대상: `main` 브랜치, 커밋 `7f16e59` 위의 스테이징된 미커밋 작업 트리 (이 보고서를 쓰기 전 미스테이징·미추적 파일 없음)
- 도구: dagster 1.13.35
- 종합 판정: **통과** (AC1~AC16의 실행 검증분 통과. 실패 0, 미실행 0)
- 사람 확인이 남은 것: AC12의 실패 알림이 화면에 1번 뜨는지. QA는 화면을 보지 않았다

## 실행 조건

- `dagster` 명령은 `.env`, `data/`, `.git`, `.venv`, `transform/target` 을 뺀 저장소 사본에서만 실행했다. 사본은 스크래치패드의 `qa_s3/` 아래에 AC마다 새로 만들고 가짜 픽스처를 넣었다.
- 사본에서는 원래 저장소의 `.venv/bin` 을 PATH 앞에 두고 `dagster`, `dbt`, `python` 을 직접 불렀다. 문서의 `uv run` 과 다르다. `uv sync --locked` 는 AC1 사본에서 따로 실행했다. 사본 안의 모듈 경로가 사본을 가리키는 것을 먼저 확인했다.
- `LENS_DUCKDB_PATH`, `DBT_TARGET_PATH`, `DBT_LOG_PATH` 는 unset, `DAGSTER_HOME` 은 사본의 `data/dagster` 로 지정했다.
- `dagster dev` 는 문서의 3000 대신 3111 (확인 시험은 3112, 3113) 포트를 썼다.
- `dagster dev` 와 `dagster-daemon run` 은 시작한 PID에만 `kill -INT` 를 보냈고 모두 종료됐다.

## 완료 기준

확인 출력은 `전체 실행 수, 상태, materialization 수, check 수, 통과하지 못한 check 수` 다.

| 기준 | 결과 | 근거 |
| --- | --- | --- |
| AC1 동기화, lint, 타입, 테스트 | 통과 | 새 사본에서 `uv sync --locked` 종료 0, `uv.lock` 동일. `ruff check` 통과, `ruff format --check` 36 files, `mypy` 21 files 문제 없음. 새 사본에서 `uv run pytest` 한 번: **191 passed**, 실패 0, 건너뜀 0, 종료 0. 원래 저장소에서 9묶음 동시 실행: 8 + 3 + 3 + 3 + 27 + 110 + 2 + 5 + 30 = 191, `--collect-only` 191과 일치. 154개보다 많음. `uv.lock` 에 pandas 0건 |
| AC2 첫 `refresh` | 통과 | `transform/target` 없는 새 사본. 종료 0, `1 SUCCESS 9 56 0`. raw 거래 32행, 규칙 9행. 카테고리 mart 17행, 합계 550,900 |
| AC3 재실행 | 통과 | 종료 0, `2 SUCCESS 9 56 0`. `_loaded_at` 을 포함한 raw 두 표와 mart 두 개의 다이제스트 동일. 신규 행 메타데이터 0 |
| AC4 수동 명령과 교차 | 통과 | `.env` 없음과 있음 두 경우 모두 수집 종료 0 "신규 0행", `dbt build` 종료 0 `PASS=65 WARN=0 ERROR=0 SKIP=0`, 이어진 `refresh` 가 `2 SUCCESS`, `3 SUCCESS` (각 `9 56 0`). DB 파일은 `data/warehouse/lens.duckdb` 하나, inode 동일, 값 동일 |
| AC5 샘플, 개인 규칙 없음 | 통과 | 종료 0, `1 SUCCESS 9 56 1`. 실패 check는 `warn_unclassified_transactions` (WARN) 하나. raw 85행, mart 23행, 합계 3,239,400 |
| AC6 잘못된 파일 | 통과 | 종료 1, `FAILURE 0 0 0`, 재시도 0. raw와 mart 다이제스트 불변. 저장된 오류: `fake_a/2026-03.csv: 필요한 컬럼을 찾지 못함: 이용일자, …`, 원인 예외 없음 |
| AC7 파일 삭제 후 | 통과 | 종료 0, `SUCCESS 9 56 0`. AC3와 다이제스트 동일 |
| AC8 DB 잠금 | 통과 | 90초 뒤 닫음: 재시도 2회, 종료 0, `SUCCESS 9 56 0`, raw 32행과 9행. 끝까지 열어 둠: 재시도 3회, 종료 1, `FAILURE 0 0 0`, "DB를 열 수 없음", raw와 mart 다이제스트 불변 |
| AC9 error 테스트 실패 | 통과 | 사본 시드의 `음식점` 카테고리를 모르는 값으로 바꿈. 종료 1, `FAILURE 9 56 3`. `relationships_` check 3개 실패(ERROR). 실패 메시지는 log 위치만 담은 고정 문구 |
| AC10 저장 내용 검사 | 통과 | AC5, AC6 사본의 `data/dagster/` 전 파일을 원문과 `\uXXXX` 형태로 검색. 심은 값 7종 0건. 대조군: `fct_card_spending_monthly` 863건(AC6) / 387건(AC5), `2026-03.csv` 8건, `필요한` 8건, `컬럼` 8건. 압축 저장분을 풀어 검색해도 심은 값 0건. 예상 밖 예외의 값이 저장되지 않는 것은 pytest(`test_only_recoverable_failures_are_retried`) 통과로 확인 |
| AC11 파일 센서 | 통과 | 새 사본에서 `dagster dev`. 시작 약 6분 뒤까지 실행 1건. `sample_card` 복사 뒤 2분 안에 2건째, 그 뒤 210초 동안 늘지 않음. 모두 `SUCCESS 9 56 0`, `card_files_changed` 가 만듦. raw 117행 |
| AC12 실패 알림 | 통과 (실행 검증분). **화면 표시는 사람 확인** | 잘못된 파일 추가: 실패 1건만 늘고 추가 뒤 약 5분까지 그대로, raw와 mart 불변. `notify_on_failure` 기록은 그 실행을 원인으로 한 `SUCCESS` 1건, 나머지 41건은 `SKIPPED`. 터미널에 "알림을 띄우지 못함" 0건. 삭제 뒤 성공 1건, 약 5분까지 총 4건 그대로. 알림 문구는 고정 상수 그대로(pytest로 확인) |
| AC13 놓친 스케줄 | 통과 | 사본 cron `23 14 * * 2`. daemon 14:17:51~14:19:33 켬(스케줄 기록 0건), 14:24:05 다시 켬. 스케줄 실행 정확히 1건 `SUCCESS 9 56 0`, 이후 240초 동안 늘지 않음. 그 밖의 실행 1건은 첫 구간의 파일 센서 |
| AC14 빈 폴더 | 통과 | `dagster-daemon run` 330초. 실행 0건. `card_files_changed` "카드 파일 없음" 6건. 스케줄 함수의 직접 호출은 pytest 통과에 포함 |
| AC15 수신 주소 | 통과 (포트 3111) | `lsof`: `127.0.0.1:3111` LISTEN. `*:3111` 0건. 3000 포트 자체는 확인하지 않았다(`-h` 없이 켠 기본 주소를 확인) |
| AC16 원본 불변, git | 통과 | 원래 저장소의 `data/`, `tests/fixtures/`, `transform/target/` SHA-256과 파일 목록, `git status --porcelain`, `git diff`, `HEAD` 가 전후 동일. `data/dagster`, `.tmp_dagster_home_*`, `~/.dagster` 없음. 사본의 `data/raw` 는 직접 넣은 파일 말고 픽스처와 동일 |

## 필수 시나리오

| 시나리오 | 결과 | 근거 |
| --- | --- | --- |
| 1. 재수집 멱등성 | 통과 | AC3, 아래 표 |
| 2. 잘못된 형식 파일 | 통과 | AC6(`job execute`), AC12(센서). 종료 코드 또는 상태 실패, 원인 메시지, 부분 적재 없음 |
| 3. `dbt build` 전체 테스트 | 통과 | AC4 `PASS=65`, AC2 check 56개 중 실패 0 |
| 4. Dagster 잡 end-to-end | 통과 | AC2(`job execute`), AC11(센서), AC13(스케줄) |

### 멱등성 실측

| 시점 | 신규 행 | raw 거래 | raw 규칙 | mart (월별 / 카테고리) | 합계 |
| --- | --- | --- | --- | --- | --- |
| 1회차 | 32 | 32 | 9 | 5 / 17 | 550,900 |
| 2회차 | 0 | 32 | 9 | 5 / 17 | 550,900 |

## 실패 재현 절차

실패한 완료 기준과 필수 시나리오가 없다.

## QA 중 발생한 일: Dagster 저장소 초기화 오류

- **현상**: AC11과 알림 대조 시험의 첫 사본 2곳에서 `alembic.util.exc.CommandError: Version table 'alembic_version' has more than one head present` 가 나고 실행이 생기지 않았다. 그 저장소는 이후에도 열리지 않았다.
- **조건**: 새 `DAGSTER_HOME` 에서 `dagster dev` 또는 `dagster-daemon run` 을 켜는 동시에, QA의 확인 스크립트가 `DagsterInstance.get()` 을 반복해서 불렀다.
- **분리 시험**: 확인 스크립트를 60초 뒤부터 부르자 두 시험 모두 정상이었다. 새 사본에서 `dagster dev` 만 켜는 시험 10회(3112, 3113 각 5회)에서 오류 0건.
- **판단**: 처음 초기화 중인 저장소를 다른 프로세스가 함께 연 것이 원인으로 보인다(추정, 원인을 직접 증명하지는 않았다). 완료 기준 실패로 보지 않았다. 첫 사본 2곳의 결과는 판정에 쓰지 않았다.
- **남는 주의점**: 설정 직후 처음 켜는 동안 다른 터미널에서 `dagster` 명령을 함께 실행하면 같은 일이 생길 수 있다. 복구 방법은 확인하지 않았다.

## 문서와 다른 점 (AC 실패 아님)

1. **알림 센서의 `SUCCESS` 는 알림 성공을 뜻하지 않는다.** 사본의 `osascript` 경로를 없는 경로로 바꾼 대조 시험에서도 센서 기록은 `SUCCESS` 였고, 터미널에만 `알림을 띄우지 못함 (FileNotFoundError)` 가 나왔다. 자동 판정은 센서 기록과 터미널 경고 부재를 함께 봐야 한다. 이 경고는 compute log를 저장하지 않으므로 터미널을 닫으면 남지 않는 것으로 보인다(UI와 저장소는 확인하지 않았다). `osascript` 가 성공해도 화면에 안 보일 수 있다는 점은 설계에 이미 적혀 있다.
2. **AC10의 바이트 검색은 압축 저장분을 보지 못한다.** `data/dagster/` 의 DB에는 압축된 항목이 있다. 이번에는 풀어서 추가로 검색했다(대조군 42건, 심은 값 0건). 검사 방법에 이 단계를 넣기를 권한다.
3. **V1의 "`dagster-daemon` 단독 실행은 쓰지 않기로 해 확인하지 않음"은 현재 기준과 맞지 않는다.** AC13, AC14가 daemon 단독 실행을 쓴다. 이번에 `-m` 없이 정의를 찾고 센서, 스케줄, 알림 센서가 동작하는 것을 확인했으므로 결과 열을 고칠 수 있다.
4. **AC4의 `.env` 경우는 `.env` 를 읽었는지 구별하지 못한다.** 적는 값이 기본 경로와 같다. 기대 결과(같은 DB, 같은 값)는 충족했다.

## 직접 확인하지 않은 부분

- macOS 알림의 화면 표시 (AC12, 사람 확인).
- V5(UI의 외부 요청), V7(30분 제한), V8(`dbt clean`)은 완료 기준이 아니며 다시 확인하지 않았다.
- 실제 Mac 종료나 잠자기를 거친 스케줄 따라잡기. AC13은 daemon을 껐다 켠 것이다.

## 특이사항

- 이 보고서를 커밋할 때 `README.md` 의 "문서" 표에 링크를 넣고 "현재 상태"를 고쳐야 한다. QA 권한 밖이라 수정하지 않았다.
- 검사 스크립트, 사본, 출력은 스크래치패드의 `qa_s3/` 에 있다. `data/` 는 해시와 파일 목록만 읽었고 내용을 열지 않았다.
