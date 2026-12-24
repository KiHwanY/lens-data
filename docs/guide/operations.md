# 운영 설명서

자동 실행, 문제 해결, 정리, 백업에 관한 설명입니다. 자료를 넣는 방법은 [사용 설명서](usage.md)를 봅니다. 모든 명령은 저장소 루트에서 실행합니다.

## 자동으로 실행하기

Dagster를 켜 두면 파일이 바뀌었을 때, 그리고 매주 월요일 08:00(한국 시간)에 수집과 `dbt build` 를 대신 실행하고 [주간 리포트](usage.md#주간-리포트-보기)를 다시 만듭니다.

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

화면 없이 한 번만 실행하려면 아래를 씁니다.

```bash
uv run dagster job execute -m orchestration.definitions -j card_refresh
```

## 실패했을 때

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

실행 기록은 `data/dagster/` 에 있습니다. 가맹점명, 금액, 책 제목, 운동 기록은 없지만 카드사, 파일 이름, 폴더 경로가 있으므로 공유하지 않습니다. 실패했을 때의 터미널 출력과 `transform/target/` 의 `dbt.log` 에는 가맹점명, 금액, 책 제목이 섞일 수 있으니 공유하거나 AI 도구에 붙여 넣지 않습니다.

## 로그인하면 저절로 켜지게 하기 (선택)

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

## 쌓이는 파일 정리하기

| 폴더 | 한 해에 늘어나는 양(추정) | 정리 |
| --- | --- | --- |
| `transform/target/` | 거의 없음 | 성공한 자동 실행의 폴더는 저절로 지웁니다. 실패한 실행의 폴더는 원인을 볼 수 있게 남깁니다 |
| `data/dagster/` | 약 1GB | 저절로 지우지 않습니다. 아래를 봅니다 |
| `data/raw/fx/`, `data/raw/weather/` | 약 40MB | 그대로 둡니다. 각 폴더에서 이름이 가장 뒤인 파일만 쓰므로, 급하면 앞의 것을 지워도 됩니다 |
| `data/reports/week-*.html` | 직접 만든 만큼 | 필요 없으면 지웁니다 |

**로그인 자동 시작을 등록했다면** 아래 작업은 먼저 해제(`bootout`)하고, 끝낸 뒤 다시 등록(`bootstrap`)합니다. 프로세스만 끄면 작업 도중에 저절로 다시 켜집니다.

실패한 실행의 폴더까지 비우려면 Dagster를 끈 뒤 아래를 실행합니다.

```bash
uv run dbt clean --project-dir transform --profiles-dir transform
```

`data/dagster/` 가 너무 커지면 Dagster를 끄고 이 폴더를 지운 뒤 아래로 다시 만듭니다. **지난 실행 기록은 되살릴 수 없습니다.** 수집한 데이터와 리포트는 그대로이고, 다시 켜면 소스마다 한 번씩 실행됩니다. `.env` 의 `DAGSTER_HOME` 은 이미 있으므로 다시 적지 않습니다.

```bash
mkdir -p data/dagster && ln -s ../../dagster.yaml data/dagster/dagster.yaml
```

## 백업과 복구

아래는 잃으면 되살릴 수 없고 git에도 올라가지 않습니다. DB, 리포트, 실행 기록은 다시 만들 수 있어 백업하지 않아도 됩니다.

- `data/raw/`: 카드 CSV, 분류 규칙, `books.csv`, 뽑은 운동
- `ingestion/cards/` 에서 커밋하지 않은 매핑
- `.env`

**이 파일들에는 카드번호, 가맹점명, 위치가 있을 수 있습니다.** 암호화한 디스크에만 두고 클라우드 폴더, 메신저, 저장소에는 두지 않습니다.

방법은 둘 중 하나를 고릅니다.

- **Time Machine (추천)**: 백업 디스크를 정할 때 [암호화](https://support.apple.com/guide/mac-help/keep-your-time-machine-backup-disk-secure-mh21241/mac)를 켭니다. 건강 기록 전체가 든 `data/inbox/` 는 [제외 목록](https://support.apple.com/guide/mac-help/exclude-files-from-a-time-machine-backup-mh15622/mac)에 넣습니다. 제외해도 Mac 안의 로컬 스냅샷에는 남을 수 있습니다.
- **직접 복사**: 카드나 `books.csv` 를 고친 날, 암호화한 외장 디스크에 묶어 둡니다. `디스크이름` 을 바꿔서 실행합니다.

```bash
tar -czf "/Volumes/디스크이름/lens-$(date +%Y%m%d).tar.gz" data/raw ingestion/cards .env
```

`.env` 가 없다면 명령에서 `.env` 를 뺍니다.

되살리는 순서는 아래와 같습니다. **쓰고 있는 저장소에서 풀면 그 뒤에 고친 `books.csv` 와 분류 규칙을 묻지 않고 덮어씁니다.** 새로 받은 저장소에서만 합니다.

1. 저장소를 다시 받고 `uv sync` 를 실행합니다.
2. 저장소 루트에서 `tar -xzf 묶음파일` 로 풉니다. Time Machine이면 위의 폴더와 파일을 제자리에 복원합니다.
3. 저장소의 위치가 달라졌으면 `.env` 의 `DAGSTER_HOME`(적었다면 `LENS_DUCKDB_PATH` 도)을 고칩니다.
4. 수집하고 모델과 리포트를 만듭니다. 쓰지 않던 소스의 실패는 무시해도 됩니다. `.env` 에 `LENS_OFFLINE=1` 이 있으면 인터넷 없이도 됩니다.

```bash
for source in card workout reading weather fx; do uv run python -m ingestion $source; done; uv run dbt build --project-dir transform --profiles-dir transform && uv run python -m reports
```

5. 자동 실행을 썼다면 위의 "쌓이는 파일 정리하기"에 있는 마지막 명령으로 기록 폴더를 만들고 다시 켭니다. 로그인할 때 켜지게 했다면 다시 등록합니다.

수집 시각만 복구한 날로 바뀌고 나머지 값은 같습니다.

## 의존성 갱신

보안 문제가 있거나, 새 기능이 필요하거나, 지원이 끝나 갈 때만 올립니다. dbt-core 1.12의 지원은 2027년 7월 15일에 끝나므로 2027년 6월에 다음 버전을 정합니다. 근거는 [도구 결정 기록](../decisions/001-tooling.md)에 있습니다.

```bash
uv lock --upgrade && uv sync && uv run pytest
```

통과하면 `uv.lock` 만 따로 커밋합니다. 실패하면 아래로 되돌립니다.

```bash
git checkout uv.lock && uv sync
```

## 모델 문서 보기

```bash
uv run dbt docs generate --project-dir transform --profiles-dir transform
```

```bash
uv run dbt docs serve --project-dir transform --profiles-dir transform
```

생성물(`transform/target/`)에는 실행 방법에 따라 저장소의 절대 경로가 들어갈 수 있으므로 공유하지 않습니다.
