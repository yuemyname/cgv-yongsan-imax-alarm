# CGV 서울 IMAX 예매 오픈 알리미

**텔레그램 봇: [@yongambotonlymebot](https://t.me/yongambotonlymebot)** → 링크를 열고 `/start`

서울 CGV IMAX관 5곳(용산아이파크몰·영등포타임스퀘어·왕십리·압구정·천호)의 예매 오픈을 매분 확인해서 텔레그램으로 알려줍니다. 극장과 영화를 골라서 받을 수 있고, 처음 IMAX 예매가 열린 영화는 영화 선택과 상관없이 알려줍니다. 조회만 하고 예매는 하지 않습니다. 비공식 개인 프로젝트이며 CGV와 관련이 없습니다.

- 지금 운영: AWS Lambda(서울 리전) + EventBridge 1분 스케줄 → `lambda/lambda_function.py` (아래 "AWS Lambda" 부분 참고)
- 아래 "설정"은 처음 만들었던 GitHub Actions 버전(용산만, `cgv_open_alert.py`) 설명이에요. 해외 IP 차단 때문에 지금은 꺼 둔 상태예요.

## 설정

1. **텔레그램 봇 만들기**
   - 텔레그램에서 `@BotFather` → `/newbot` → 봇 토큰 복사
   - 만든 봇에게 아무 메시지나 보낸 뒤 `https://api.telegram.org/bot<토큰>/getUpdates` 를 열어 `"chat":{"id": ...}` 숫자 복사
2. **GitHub에 Public 저장소를 만들고** 이 폴더 내용을 그대로 올리기 (`.github/workflows/` 포함)
3. 저장소 **Settings → Secrets and variables → Actions → New repository secret**
   - `TELEGRAM_BOT_TOKEN`
   - `TELEGRAM_CHAT_ID`
4. **Actions 탭 → "CGV 용산 IMAX 오픈 알림" → Run workflow** 에서 `텔레그램 알림만 테스트` 를 체크하고 실행
   - "🔔 CGV 알리미 테스트" 메시지가 오면 성공. 이후 5분마다 자동 실행됩니다.

## 참고

- 특정 영화만 받으려면 `cgv_open_alert.py` 의 `MOVIE_KEYWORD = "듄"` 처럼 수정
- 30분 정도 조회가 계속 실패하면 경고 알림이 한 번 옵니다 (CGV API 변경 또는 차단 가능성)
- 끄려면 Actions 탭에서 워크플로 → `···` → Disable workflow
- Public 저장소는 60일 동안 커밋이 없으면 GitHub이 예약 실행을 자동으로 멈춥니다. 메일이 오면 다시 Enable 하면 됩니다.

## AWS Lambda (서울 리전) 버전 — 현재 운영 중

CGV는 해외 IP(GitHub Actions)를 차단해서, 실제 운영은 `lambda/lambda_function.py` 를 AWS Lambda 서울 리전에서 돌립니다.

### 구독자용 사용법 (텔레그램 봇)
- 기본은 **비공개**: 관리자(`TELEGRAM_CHAT_ID`)와 `ALLOWED_CHATS`(쉼표 구분 chat id)만 봇을 쓰고 알림을 받음. 다른 사람이 누르면 "개인용" 안내만 나가고 구독 정보는 지워짐. 공개로 돌리려면 `PUBLIC_BOT=1`
- 이미 들어온 다른 구독자 정리: 콘솔 테스트 이벤트 `{"prune_subs": true}`
- `/start` — 안내 + 극장 선택 버튼
- `/cinema` — 알림 받을 극장 켜고 끄기 (용산아이파크몰, 압구정, 영등포타임스퀘어, 왕십리, 천호). 예전 이름 `/settings` 도 동작
- `/movies` — 알림 받을 영화 고르기 (기본: 전체 영화. 하나라도 고르면 고른 영화만)
- `/status` — 지금 설정(극장, 영화) 보기
- 극장 날짜 목록에 **새 예매 날짜**가 생기면 그 극장 구독자에게 알림 (📅, 그날 IMAX 회차가 있으면 IMAX 표시)
- 극장에 **처음으로 IMAX 예매가 열린 영화**는 영화 선택과 상관없이 알림 (형식은 🎬 IMAX 예매 오픈과 같음, 알림의 ➕ 버튼으로 바로 영화 추가)
- `/stop` — 알림 끄기
- 알림(봇 대화방, 채널)은 **시간마다 링크**: 누르면 영화별 예매 화면이 그 영화·극장·날짜로 열리고 그 회차가 강조됨 (`movieBook/movie?movNo=&siteNo=&siteNm=&scnYmd=&scnsNo=&scnSseq=`). 좌석 화면은 주소로 바로 못 열어서 강조된 회차를 한 번 누르면 됨. 채널 알림(IMAX·4DX·SCREENX)도 같음
- `/statss` — (관리자만) 구독자 수, 극장별 인원, 채널 구독자 수, 최근 가입 30명. `/statss all` 은 전체 목록. 다른 사람이 보내면 도움말만 나옴
- 명령어 메뉴를 바꾼 뒤에는 콘솔 테스트 이벤트 `{"setup_commands": true}` 로 다시 등록 (관리자 대화방에만 `/statss` 가 메뉴에 보임)


### 조회 순서 (극장마다)
1. 날짜 목록(BySite)에 새로 생긴 날짜
2. **마지막 IMAX 오픈일 다음 날**: 날짜 목록에 아직 없어도 회차 조회(searchMovScnInfo)로 미리 확인. 회차가 있으면 새 날짜로 알리고 기록
3. 우선 감시 영화의 새 날짜
4. 마지막 IMAX 오픈일 이후 날짜 → 5. 나머지 앞 날짜
- 마지막 IMAX 오픈일은 상태 파일 `frontier` 에 극장별로 저장 (전체 조회 때 다시 계산, 그 사이엔 더 뒤 날짜에 IMAX가 보이면 늘림). 30초 확인도 2번을 함

### 구성
- 함수: `cgv-test` (ap-northeast-2), Python 3.13, 제한 시간 3분
- 1분 조회: EventBridge 규칙 `cgv-imax-alert-every-5min`(이름만 5min, 실제 `rate(1 minute)`) — 구독자가 있는 극장만 조회, 구독자별로 자기 극장 알림만 발송
  - 매분 모든 열린 날짜 확인 (극장 5곳은 동시에 조회, 극장 안에서는 날짜 순서대로 0.3초 간격)
  - CGV 요청을 줄이고 싶으면 환경변수 `FULL_SCAN_SEC=290`: 매분은 새 날짜 + IMAX 없는 날짜만, 약 5분마다 전체 조회
  - 실행이 겹치면 건너뜀(`scan.lock`), 연속 실패 시 2·4·8…최대 30분 간격으로 자동 감속
- 봇 명령: Lambda Function URL(인증 NONE) → 텔레그램 웹훅. 텔레그램 비밀 토큰 헤더로 요청 검증(토큰에서 파생, 별도 설정 불필요)
- S3 버킷 `cgv-imax-alert-state-497597443603`: `cgv-imax-state.json`(본 회차/추적 극장/IMAX 있는 날짜/극장별로 본 IMAX 영화), `scan.lock`(겹침 방지), `subscribers.json`(구독자별 극장/영화)
- 새로 구독자가 생긴 극장은 기존 회차로 알림을 보내지 않고 기준선만 잡음
- 봇을 차단한 구독자는 자동 삭제, 조회 실패 경고는 관리자(`TELEGRAM_CHAT_ID`)에게만
- 환경변수: `STATE_BUCKET`, `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID`, `MOVIE_KEYWORD`(선택), `FULL_SCAN_SEC`(선택, 기본 0)

### 관리자용 테스트 이벤트
- `{"test_notify": true}` — 관리자에게 테스트 알림
- `{"setup_webhook": "<Function URL>"}` — 웹훅/명령 메뉴 (재)등록. 봇 토큰을 바꾸면 다시 실행

### 끄기
- 조회 중지: Lambda → 구성 → 트리거에서 EventBridge 규칙 비활성화
- 봇 중지: Function URL 삭제

GitHub Actions 워크플로는 비활성화되어 있습니다.

### 오류 확인
- CGV 요청이 실패하면 관리자(`TELEGRAM_CHAT_ID`)에게 **바로** 텔레그램 알림: 극장, API(`searchSiteScnscYmdListBySite` 날짜 목록 / `searchMovScnInfo` 상영 회차), HTTP 코드. 같은 오류는 정상화될 때까지 한 번만, 정상화되면 ✅ 복구 알림
- 로그: CloudWatch → 로그 그룹 `/aws/lambda/cgv-test` → "모든 로그 스트림 검색"에 `"API 오류"`
- CloudShell(콘솔 오른쪽 위 `>_`)에서:
  `aws logs filter-log-events --log-group-name /aws/lambda/cgv-test --filter-pattern '"API 오류"' --start-time $(( ($(date +%s)-86400)*1000 )) --query 'events[*].message' --output text`
- 로그 요약: CloudShell에서 `tools/cgvstats.sh` 내용을 `~/.cgvstats.sh`로 저장하고 `source ~/.cgvstats.sh` → `cgvstats 1d` (실행/실패/알림/API 오류/시간대별 요약)
- `SCAN_SECOND` (선택): 매분 이 초에 조회 시작 (예: `0` → 매분 00초). AWS 스케줄은 초 단위를 못 맞춰서, 호출된 뒤 그 초까지 기다렸다가 조회함 (호출당 최대 약 60초 대기, 그만큼 Lambda 실행 시간 증가)
- `PRIORITY_MOVIES` (선택): 우선 감시 영화 `movNo:이름` 쉼표 구분 (예: `30001943:어벤져스 둠스데이,30001790:듄-파트 3`). 매 조회마다 극장별로 이 영화의 IMAX 날짜(`searchSiteScnscYmdListByMov`, `attrCd=04`)를 확인해서, 새 날짜가 생기면 빠른 조회에서도 그 날짜를 바로 상세 조회 → 이미 다른 IMAX가 있는 날에 열려도 1~2분 안에 알림. 영화·극장당 매분 1번 호출 추가
- `ALL_FORMAT_MOVIES` (선택): IMAX 없이 일반관으로도 알릴 영화 movNo 쉼표 구분 (예: `30001943`). 이 영화는 2D·4DX 등 모든 상영관의 새 회차를 알리고(메시지에 `[2D]`처럼 형식 표시), 우선 감시도 IMAX 필터 없이 전체 상영 날짜로 확인
- 알림 링크: 각 날짜·영화 줄을 누르면 CGV 예매 페이지가 그 극장·날짜·영화로 바로 열림 (`https://cgv.co.kr/cnm/movieBook/cinema?siteNo=0013&siteNm=용산아이파크몰&scnYmd=20261216&movNo=30001790`). 📅 새 날짜는 극장·날짜로 열림
- 테스트 이벤트 `{"test_alert": true}`: 링크가 들어간 예시 알림을 관리자에게 보냄
- 채널 알림: `CHANNEL_ID`(예: `@cgvimax`, 봇이 채널 관리자여야 함), `CHANNEL_SITES`(기본 `0013` 용산), `CHANNEL_ALL_FORMAT`(1이면 일반관 회차도), `CHANNEL_DATES`(1이면 📅 새 날짜도). 기본은 용산·모든 영화·IMAX 회차만. 테스트 이벤트 `{"test_channel": true}`
- 특별관 채널: `FORMAT_CHANNELS`(예: `@yong4dx:4DX,@yongscreenx:SCREENX`, 형식 뒤에 `:0013+0074`처럼 극장 지정 가능, 기본 용산). 그 채널에는 해당 극장의 4DX/SCREENX 새 회차만, 모든 영화, 관 이름과 함께 보냄. 형식은 상영 형식(`movkndDsplNm`)으로 판단 (`4DX 2D`, `ULTRA 4DX 2D`, `SCREENX 2D`, `SCREENX DOLBY ATMOS 2D`; 4DX관의 일반 2D 상영은 제외). 처음 켜면 기존 회차는 기준선만 잡고 알리지 않음. 봇 구독자와 IMAX 채널, 빠른 조회 건너뛰기 기준, 첫 오픈 판단은 그대로 IMAX 기준. `{"test_channel": true}` 는 형식 채널에도 연결 확인 메시지를 보냄 (`{"test_channel": "@a,@b"}` 면 그 채널만)
- KOBIS 예고 알림 🔮: 영화관입장권 통합전산망(KOBIS) 상영내역을 30분마다(전체 조회 때) 극장당 1번 조회(`findShowHistorySc.do` 폼 POST, 토큰 불필요). CGV에 아직 없는 IMAX 회차가 KOBIS에 등록되면 "CGV 예매 전" 예고 알림. 극장이 KOBIS에 스케줄을 먼저 보내는 경우가 있음 (예: 영등포 12/21 듄3 IMAX가 CGV 오픈 전에 KOBIS에 등록됨). `KOBIS_SCAN_SEC`(기본 1800, 0=끔), `KOBIS_DAYS`(기본 35), `KOBIS_NOTIFY`(`admin` 기본=관리자만, `subs`=극장 구독자+채널). 처음 실행 때는 지금 CGV에 없는 KOBIS 일정을 관리자에게 한 번 요약. KOBIS 실패는 CGV 알림에 영향 없음

### 알림 속도 관련 (2026-12)
- 날짜 단위 즉시 전송: 날짜 하나를 조회하자마자 새 회차/새 날짜를 바로 보냄 (실행 전체가 끝나길 기다리지 않음). 한 번에 여러 날짜가 열리면 날짜마다 메시지
- 조회 순서: 극장에 새로 열린 날짜 → 우선 감시 영화의 새 날짜 → 나머지
- 받는 곳(구독자·채널)에는 동시에 전송
- `PRIORITY_SITES`: 우선 감시(`searchSiteScnscYmdListByMov`)를 이 극장만 (예: `0013`)
- `LIGHT_CHECK_SECOND`(예: `32`) + `LIGHT_SITES`(기본 `0013`): 매분 실행 뒤 같은 분의 그 초에 해당 극장의 날짜 목록과 우선 영화 날짜만 다시 보고, 새 날짜만 조회해서 알림 → 새 날짜 감지 주기 약 30초. 실패해도 실패 횟수/백오프에 넣지 않음
- 람다 메모리 256MB (30초 확인으로 실행 시간이 늘어도 무료 한도 안)
- 텔레그램 발송: 초당 25통으로 제한(봇 전체 한도 약 30통). 429 응답은 `retry_after`가 3초 이하면 그 자리에서 기다렸다 재시도, 길면 재전송 대기열
- 재전송 대기열(`cgv-outbox.json`, S3): 429·5xx·연결 실패만 저장. 매 실행(30초 확인 포함) 끝에 때가 된 것만 재전송, 간격 30초→1분→2분…최대 10분, 10번 실패하거나 6시간 지나면 포기(채널이면 관리자 알림). 403 차단 사용자는 구독 해지
- 보내는 순서: 관리자 → 채널 → 구독자

