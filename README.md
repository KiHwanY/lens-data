# Lens

흩어진 내 생활 데이터(지출, 운동, 독서, 날씨 등)를 모아 매주 자동 리포트를 만드는 개인 데이터 플랫폼입니다. 데이터는 로컬에만 둡니다.

## 현재 상태

| 단계 | 내용 | 상태 | 설계 | QA |
| --- | --- | --- | --- | --- |
| 0 | 기반 | 완료 | [stage-0](docs/stages/stage-0.md) | [보고서](docs/qa/stage-0-report.md) |
| 1 | 첫 파이프라인(지출) | 완료 | [stage-1](docs/stages/stage-1.md) | [보고서](docs/qa/stage-1-report.md) |
| 2 | dbt 본격화(카테고리) | 완료 | [stage-2](docs/stages/stage-2.md) | [보고서](docs/qa/stage-2-report.md) |
| 3 | 오케스트레이션 | 완료 | [stage-3](docs/stages/stage-3.md) | [보고서](docs/qa/stage-3-report.md) |
| 4 | 소스 확장 | 완료 | [stage-4](docs/stages/stage-4.md) | [4a](docs/qa/stage-4a-report.md), [4b](docs/qa/stage-4b-report.md) |
| 5 | 주간 리포트 | 완료. 로그인 자동 시작은 사용자 확인 대기 | [stage-5](docs/stages/stage-5.md) | [보고서](docs/qa/stage-5-report.md) |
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

결과는 `data/warehouse/lens.duckdb` 의 `marts.fct_card_spending_monthly`(월별)와 `marts.fct_card_spending_by_category_monthly`(월별 카테고리별)에 있습니다. `dbt build` 가 오류 없이 끝났을 때만 결과를 믿습니다. 매핑을 고쳤다면 이 DB 파일을 지우고 다시 실행합니다. 원본은 `data/raw/` 에 그대로 있어 같은 결과를 다시 만들 수 있습니다. 새 버전의 코드를 받은 뒤에는 `dbt build` 보다 수집 명령을 먼저 실행합니다. 수집할 때 새 표가 만들어집니다.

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

### 운동 기록 넣기 (Apple 건강)

**아직 실제 내보내기 파일로 확인하지 않았습니다.** Apple이 파일 형식을 공개하지 않아 공개된 글을 보고 만들었습니다. 운동을 찾지 못하거나 시각, 단위를 읽지 못하면 아무것도 바꾸지 않고 실패합니다. 하지만 거리 항목의 이름이 다르면 실패하지 않고 거리만 비고, 운동 시간이 적혀 있지 않으면 시작과 끝의 차이를 씁니다. 처음 넣을 때는 화면에 나오는 "거리가 있는 운동" 수와 운동 몇 건의 값을 건강 앱과 비교합니다. 넣기 전에 [4단계 설계](docs/stages/stage-4.md)의 "형식을 미리 확인하는 방법"으로 확인할 수 있습니다.

내보낸 zip에는 심박, 수면, 생년월일, 이동 경로까지 건강 기록 전체가 들어 있습니다. 프로그램은 운동의 종목, 시각, 시간, 거리만 뽑고 나머지는 저장하지 않습니다. zip은 저장소나 AI 도구에 올리지 않습니다.

1. 아이폰의 건강 앱에서 오른쪽 위 프로필 → **모든 건강 데이터 내보내기**를 누릅니다.
2. AirDrop으로 Mac에 보냅니다. 메일이나 메신저, 클라우드는 쓰지 않습니다.
3. 임시 보관함을 만들고 zip **하나만** 그대로 옮깁니다. 압축은 풀지 않습니다.

```bash
mkdir -p data/inbox/health
```

4. 운동을 뽑은 뒤 위의 `dbt build` 를 실행합니다.

```bash
uv run python -m ingestion workout
```

5. "zip을 지워도 됩니다"가 나오면 zip을 지우고 **휴지통도 비웁니다.** 다운로드 폴더의 사본도 지웁니다.

뽑은 운동은 `data/raw/workout/` 에 남아 zip 없이도 DB를 다시 만들 수 있습니다. 새로 내보내면 이전 운동까지 모두 들어 있으므로, 앱에서 고치거나 지운 운동도 그대로 반영됩니다. 매주 내보낼 필요는 없습니다. 결과는 `marts.fct_workout_daily` 에 있습니다. 다른 앱이 같은 운동을 함께 기록했으면 하나만 세고, 뺀 건수는 `duplicate_count` 에 보입니다.

### 독서 기록 적기

빈 양식을 복사해 책 한 권을 한 줄로 적습니다.

```bash
mkdir -p data/raw/reading && cp -n ingestion/templates/books.csv data/raw/reading/books.csv
```

```csv
제목,시작일,완독일,쪽수
가짜 소설,2026-01-02,2026-01-10,320
상상 과학책,2026-02-01,,
```

- 꼭 적어야 하는 것은 제목뿐입니다. 책을 시작할 때 한 줄을 더하고, 다 읽으면 완독일을 채웁니다. 다시 읽은 책은 시작일을 다르게 해 한 줄 더 적습니다.
- 쉼표의 수는 줄마다 같아야 합니다. 쉼표가 든 제목은 큰따옴표로 감쌉니다.
- 줄을 고치거나 지우면 결과도 바뀝니다. **이 파일이 유일한 원본이고 git에 올라가지 않으므로 백업은 직접 해야 합니다.**

```bash
uv run python -m ingestion reading
```

그다음 위의 `dbt build` 를 실행합니다. 결과는 `marts.fct_reading_daily`(다 읽은 날별 권수와 쪽수)에 있고, 책 제목은 들어가지 않습니다.

### 날씨 받기

위치를 설정하기 전에는 날씨를 받지 않고 나머지만 동작합니다. 쓰려면 `.env` 에 위도와 경도를 **소수 첫째 자리까지만** 직접 적습니다. 저장소, 이슈, AI 대화에는 적지 않습니다.

```dotenv
LENS_WEATHER_LOCATION=위도,경도
```

```bash
uv run python -m ingestion weather
```

- 약 10km로 반올림한 좌표, 고정된 시작일(2020-01-01), 어제 날짜가 Open-Meteo 서버(해외)로 전송됩니다. 더 자세히 적어도 줄여서 보냅니다. 운동이나 지출 기록은 보내지 않습니다. 좌표는 그 서버의 로그에 남을 수 있습니다.
- 처음 한 번은 위 명령과 `dbt build` 를 직접 실행합니다. 그 뒤에는 월요일마다 자동으로 받습니다. 위치를 바꿨을 때도 직접 실행하며, 과거 날씨까지 새 위치의 값으로 바뀝니다.
- **Dagster를 켜 둔 채 `.env` 를 고쳤다면 껐다 켭니다.** 켜져 있는 동안에는 예전 값을 계속 써서, 위치를 지워도 월요일에 옛 위치로 요청합니다.
- 관측값이 아니라 수치모델이 계산한 값이라 국지적인 비는 실제와 다를 수 있습니다.
- 결과는 `marts.fct_workout_weather_daily` 에 있습니다. 첫 운동일부터 마지막 운동일까지 쉰 날도 포함해 날짜별 운동량과 날씨를 보여줍니다. 하루 강수량이 1mm 이상이면 `is_wet` 입니다.
- `data/raw/weather/` 의 응답 파일에는 위치가 들어 있으므로 공유하지 않습니다.

### 환율과 해외 결제 추정

원화 금액이 아직 없는 해외 결제를 환율로 어림합니다. 가입이나 설정은 필요 없고, 요청에 내 정보가 담기지 않습니다.

```bash
uv run python -m ingestion fx
```

카드 결과 두 표의 `estimated_krw` 가 추정액입니다. **실제 지출인 `spend_krw` 에는 들어 있지 않습니다.** 거래일이나 그 앞 7일 안의 가장 가까운 유럽중앙은행 환율로 계산하며, 카드사가 청구할 금액과는 다릅니다. 환율이 없어 추정하지 못한 거래는 `unestimated_count` 에 셉니다.

### 외부 요청 끄기

`.env` 에 `LENS_OFFLINE=1` 을 적으면 날씨와 환율을 요청하지 않고 `data/raw/` 에 보관된 응답만 씁니다. 외부로 요청하는 것은 이 두 가지뿐입니다. Dagster가 켜져 있다면 껐다 켜야 적용됩니다.

### 주간 리포트 보기

마지막으로 끝난 한 주(월~일)의 지출, 카테고리, 운동과 날씨, 독서를 HTML 파일 하나로 만듭니다. 위의 수집과 `dbt build` 를 마친 뒤 실행합니다. Dagster를 켜 두면 잡이 끝날 때마다 저절로 만들어집니다.

```bash
uv run python -m reports
```

```bash
open data/reports/latest.html
```

지난 주는 그 주의 월요일을 적어 다시 만듭니다. 늦게 넣은 내역도 반영됩니다. 결과는 `data/reports/week-2026-12-14.html` 처럼 따로 생깁니다.

```bash
uv run python -m reports --week 2026-12-14
```

- **"내역 없음"은 0원이 아닙니다.** 그 주의 카드 내역이 하나도 없다는 뜻이며, 안 쓴 것인지 파일을 아직 안 넣은 것인지는 알 수 없습니다. 맨 위의 "확인할 것"과 맨 아래의 "데이터 기준일"에서 카드마다 마지막 거래일을 봅니다.
- "확인할 것"은 그 주 일요일에 거래가 없었던 카드에도 나옵니다. 내역을 다 넣었다면 무시해도 됩니다.
- 추정은 원화 금액이 없는 해외 결제를 어림한 값으로, 지출 합계와 막대에 들어 있지 않습니다.
- 비 온 날과 아닌 날의 비교는 최근 1년의 기록을 나눠 본 것입니다. 날씨가 원인이라는 뜻은 아닙니다.
- 파일을 열어도 외부로 나가는 요청은 없습니다. 출처 링크를 눌렀을 때만 그 사이트가 열립니다.
- **리포트에는 금액과 생활 습관이 들어 있습니다.** `data/` 아래라 git에 올라가지 않지만, 파일이나 화면 사진을 공유하거나 AI 도구에 올리지 않습니다.

### 자동으로 실행하기

Dagster를 켜 두면 파일이 바뀌었을 때, 그리고 매주 월요일 08:00(한국 시간)에 수집과 `dbt build` 를 대신 실행하고 [주간 리포트](#주간-리포트-보기)를 다시 만듭니다.

| 잡 | 지켜보는 곳 |
| --- | --- |
| `card_refresh` | `data/raw/card/`, 분류 규칙, 카드사 매핑 |
| `workout_refresh` | `data/inbox/health/`. zip을 지우는 것은 변경으로 보지 않습니다 |
| `reading_refresh` | `data/raw/reading/`. 파일을 지우면 독서 결과도 비웁니다 |
| `weather_refresh` | 없음. 월요일에만 실행합니다. 위치가 없으면 건너뜁니다 |
| `fx_refresh` | 없음. 월요일에만 실행합니다 |

한 소스가 실패해도 다른 소스의 잡은 실행되고 리포트도 만들어집니다. 실패한 소스는 지난번 값으로 나옵니다.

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
- **켜면 바로 수집이 시작됩니다.** 넣어 둔 파일이 있는 소스마다 1~2분 안에 처음 한 번 실행합니다.
- 파일을 넣으면 복사가 끝난 것을 확인하고 1~2분 뒤 한 번 실행합니다.
- 월요일 08:00에 꺼져 있었다면 다시 켰을 때 한 번 실행합니다.
- 꺼져 있는 동안에는 자동 실행도 알림도 없습니다.
- 카드사 매핑(`ingestion/cards/`)을 추가하거나 고쳐도 자동으로 실행합니다. 이미 수집한 파일의 매핑을 고쳤다면 DB를 지우라는 오류로 실패합니다. 이때는 DB를 지운 뒤 Jobs의 `card_refresh` 를 한 번 실행합니다.
- 시드, 모델, 파이썬 코드를 고쳤다면 Dagster를 껐다 켠 뒤 Jobs의 `card_refresh` 를 한 번 실행합니다.
- 큰 파일은 다른 곳에 받은 뒤 `data/raw/` 나 `data/inbox/health/` 로 옮깁니다. 주간 실행과 수동 실행은 복사가 끝나기를 기다리지 않습니다.

실패하면 Mac에 "카드(또는 운동, 독서, 날씨, 환율) 데이터 갱신에 실패했습니다" 알림이 뜹니다. 화면의 Runs에서 실패한 실행을 열어 원인을 봅니다.

| 원인 | 할 일 |
| --- | --- |
| 카드, 운동, 독서의 파일, 폴더, 매핑, 분류 규칙 오류 | 고치면 1~2분 뒤 자동으로 다시 실행됩니다 |
| `DB를 열 수 없음` | 1분 간격으로 3번 더 시도한 뒤의 실패입니다. DB를 연 프로그램을 닫고 Jobs에서 실패한 잡을 다시 실행합니다 |
| `서버가 응답하지 않음`, `HTTP 5xx` | 인터넷 연결을 확인합니다. 그냥 두면 다음 월요일에 빠진 기간까지 다시 받습니다. 급하면 Jobs에서 실패한 잡을 실행합니다 |
| `날씨:` 나 `환율:` 로 시작하는 그 밖의 오류, 위치 형식 오류 | 자동으로 다시 실행되지 않습니다. 고친 뒤 Jobs에서 실패한 잡을 실행합니다. "마지막 보관 파일이 손상됨"이면 `data/raw/weather/` 나 `data/raw/fx/` 의 마지막 파일을 치웁니다. 서버의 응답이 틀린 것이면 기다렸다가 다시 실행합니다. 지난 값은 그대로 남아 있습니다 |
| 독서 파일을 지운 직후의 실패 | 자동으로 다시 실행되지 않습니다. Jobs의 `reading_refresh` 를 실행합니다 |
| `dbt build 실패` | 실패한 check를 봅니다. 고친 뒤 실패한 잡을 다시 실행합니다 |
| `report/weekly` 단계의 실패 | 데이터는 이미 갱신됐고 지난 리포트가 남아 있습니다. 고친 뒤 `uv run python -m reports` 를 실행합니다 |

알림은 macOS의 "스크립트 편집기" 이름으로 처리됩니다. 알림을 누르면 스크립트 편집기가 열리는데, 원인은 거기에 없으니 닫고 Dagster 화면을 봅니다.

화면 없이 한 번만 실행하려면 아래를 씁니다.

```bash
uv run dagster job execute -m orchestration.definitions -j card_refresh
```

실행 기록은 `data/dagster/` 에 있습니다. 가맹점명, 금액, 책 제목, 운동 기록은 없지만 카드사, 파일 이름, 폴더 경로가 있으므로 공유하지 않습니다. 실패했을 때의 터미널 출력과 `transform/target/` 의 `dbt.log` 에는 가맹점명, 금액, 책 제목이 섞일 수 있으니 공유하거나 AI 도구에 붙여 넣지 않습니다. 실행할 때마다 `transform/target/` 에 폴더가 하나씩 쌓입니다. Dagster를 끈 뒤 아래로 비웁니다.

```bash
uv run dbt clean --project-dir transform --profiles-dir transform
```

### 로그인하면 저절로 켜지게 하기 (선택)

등록하면 창을 열어 두지 않아도 자동 실행이 돕니다. 08:00에 Mac이 꺼져 있거나 잠들어 있었다면 다시 쓸 때 한 번 실행합니다. **잠자기에서 깬 뒤의 실행과 이 방법에서의 실패 알림은 아직 실제로 확인하지 않았습니다.** 위의 "처음 한 번만 설정합니다"를 먼저 마치고, 켜 둔 `dagster dev` 는 끕니다.

설정 파일을 만듭니다. 저장소 루트에서 실행하면 경로가 저절로 채워집니다.

```bash
mkdir -p ~/Library/LaunchAgents && (umask 077 && cat > ~/Library/LaunchAgents/local.lens.dagster.plist <<PLIST
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
<key>Label</key><string>local.lens.dagster</string>
<key>ProgramArguments</key>
<array><string>$PWD/.venv/bin/dagster-daemon</string><string>run</string></array>
<key>WorkingDirectory</key><string>$PWD</string>
<key>EnvironmentVariables</key>
<dict><key>DAGSTER_HOME</key><string>$PWD/data/dagster</string></dict>
<key>RunAtLoad</key><true/>
<key>KeepAlive</key><true/>
<key>StandardOutPath</key><string>/dev/null</string>
<key>StandardErrorPath</key><string>/dev/null</string>
</dict>
</plist>
PLIST
)
```

등록하면 바로 켜지고, 다음부터는 로그인할 때 켜집니다. **켜면 1~2분 안에 넣어 둔 파일의 수집이 시작됩니다.**

```bash
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/local.lens.dagster.plist
```

코드나 `.env` 를 고쳤거나 `uv sync` 를 했다면 다시 시작합니다.

```bash
launchctl kickstart -k gui/$(id -u)/local.lens.dagster
```

그만 쓰려면 해제하고 설정 파일을 지웁니다.

```bash
launchctl bootout gui/$(id -u)/local.lens.dagster
```

```bash
rm ~/Library/LaunchAgents/local.lens.dagster.plist
```

- 등록한 동안에는 `dagster dev` 를 켜지 않습니다. 자동 실행이 둘이 됩니다. 화면은 아래로 봅니다.

```bash
uv run dagster-webserver
```

- 출력은 저장하지 않습니다. 오류에 가맹점명이나 금액이 섞일 수 있기 때문입니다. 켜지지 않는 것 같으면 해제한 뒤 터미널에서 `uv run dagster-daemon run` 으로 이유를 봅니다.
- 다시 시작하거나 해제하는 것은 실행 중인 잡이 없을 때 합니다. 도중에 끄면 그 실행이 "진행 중"으로 남아 최대 30분 동안 다음 실행을 막습니다.
- `dbt clean` 처럼 Dagster를 끄고 할 일이 있으면 해제(`bootout`)한 뒤 작업하고 다시 등록(`bootstrap`)합니다. 프로세스만 종료하면 저절로 다시 켜집니다.
- 저장소 폴더를 옮기면 해제하고 처음부터 다시 등록합니다.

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

운동과 독서는 아래로 넣습니다.

```bash
mkdir -p data/inbox/health data/raw/reading && uv run python -m zipfile -c data/inbox/health/export.zip tests/fixtures/health/export.xml && cp -n tests/fixtures/raw/reading/books.csv data/raw/reading/books.csv
```

기대 결과는 운동 5회 16,050초(중복 1건 제외), 다 읽은 책 3권 640쪽입니다. **실제 기록을 넣기 전에** `data/inbox/health/export.zip`, `data/raw/workout/`, `data/raw/reading/books.csv` 도 지웁니다.

**실제 카드를 넣기 전에** `data/raw/card/sample_card/` 와 `data/warehouse/lens.duckdb` 를 지웁니다. 남겨 두면 가짜 지출이 실제 지출과 함께 집계됩니다. 가짜 데이터로 만든 `data/reports/` 의 리포트도 지웁니다.

날씨와 환율은 외부에 요청하지 않고 가짜 응답으로 시험할 수 있습니다. 먼저 `.env` 에 `LENS_OFFLINE=1` 을 적습니다.

```bash
mkdir -p data/raw/weather/open_meteo data/raw/fx/ecb && cp -n tests/fixtures/api/weather.json data/raw/weather/open_meteo/20261219T000000Z.json && uv run python -m zipfile -c data/raw/fx/ecb/20261219T000000Z.zip tests/fixtures/api/eurofxref-hist.csv
```

`sample_card` 의 12월 해외 거래 1건이 150,000원으로 추정됩니다. **실제로 쓰기 전에** 이 파일 두 개와 `.env` 의 `LENS_OFFLINE=1` 을 지웁니다. 남겨 두면 잡이 성공으로 끝나도 새 값을 받지 않습니다.

### 테스트

```bash
uv run pytest
```

## 데이터 출처

- 날씨: [Weather data by Open-Meteo.com](https://open-meteo.com/), [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). 하루 단위로 받아 운동 기록과 결합했습니다. Open-Meteo는 Copernicus Climate Change Service(ERA5) 등의 자료를 사용합니다. 비상업 용도로만 무료입니다.
- 환율: [유럽중앙은행 기준환율](https://www.ecb.europa.eu/stats/policy_and_exchange_rates/euro_reference_exchange_rates/html/index.en.html). 유로 기준값을 원화 기준으로 다시 계산했습니다. 정보 제공용 환율이며 거래에 쓰는 값이 아닙니다.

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
| [docs/stages/stage-4.md](docs/stages/stage-4.md) | 4단계 설계: 운동, 독서, 날씨, 환율 |
| [docs/stages/stage-5.md](docs/stages/stage-5.md) | 5단계 설계: 주간 리포트(HTML)와 상시 실행 |
| [docs/qa/stage-0-report.md](docs/qa/stage-0-report.md) | 0단계 완료 기준 검증 결과 |
| [docs/qa/stage-1-report.md](docs/qa/stage-1-report.md) | 1단계 완료 기준 검증 결과 |
| [docs/qa/stage-2-report.md](docs/qa/stage-2-report.md) | 2단계 완료 기준 검증 결과 |
| [docs/qa/stage-3-report.md](docs/qa/stage-3-report.md) | 3단계 완료 기준 검증 결과 |
| [docs/qa/stage-4a-report.md](docs/qa/stage-4a-report.md) | 4단계 중 운동, 독서의 완료 기준 검증 결과 |
| [docs/qa/stage-4b-report.md](docs/qa/stage-4b-report.md) | 4단계 중 날씨, 환율의 완료 기준 검증 결과 |
| [docs/qa/stage-5-report.md](docs/qa/stage-5-report.md) | 5단계 완료 기준 검증 결과 |
| [WORK_LOG.md](WORK_LOG.md) | 작업 이력 |
| [.claude/agents/architect.md](.claude/agents/architect.md) | 설계 담당 에이전트 지침 |
| [.claude/agents/reviewer.md](.claude/agents/reviewer.md) | 검수 담당 에이전트 지침 |
| [.claude/agents/qa.md](.claude/agents/qa.md) | 검증 담당 에이전트 지침 |
