"""
CGV 서울 IMAX 예매 오픈 알리미 - AWS Lambda (서울 리전) 버전, 구독자별 극장/영화 선택

하나의 Lambda 가 세 가지 일을 합니다.
  1) EventBridge 1분 스케줄  -> 구독자가 있는 극장만 조회, 새 IMAX 회차를 구독자별로 알림
     기본: 매분 모든 날짜 확인 (극장들은 동시에 조회)
     FULL_SCAN_SEC 를 주면: 그 간격으로만 전체 조회, 나머지는 새 날짜 + IMAX 없는 날짜만 (빠른 조회)
     (실행이 겹치면 건너뜀, 연속 실패 시 조회 간격을 2,4,8..최대 30분으로 늘림)
     CGV 요청이 실패하면 관리자에게 알림 (어느 극장, 어느 API, HTTP 코드). 일부 극장의 500/타임아웃은
     3분 연속일 때만, 429/403 등은 바로. 같은 오류는
     정상화될 때까지 한 번만 알리고, 정상화되면 복구 알림. 로그에는 "[API 오류]" 로 남김
     극장 날짜 목록에 새 예매 날짜가 생기면 그 극장 구독자에게 알림 (IMAX 회차 유무 표시)
     구독자가 고른 영화만 알림. 단, 극장에 처음 IMAX 예매가 열린 영화는 영화 선택과 상관없이 알림
     KOBIS(영화관입장권 통합전산망) 상영내역을 30분마다(전체 조회 때) 서울 IMAX 5곳 모두 보고, CGV에 아직 없는 IMAX 회차가
     등록되면 🔮 예고 알림 (기본은 관리자에게만, KOBIS_NOTIFY=subs 면 극장 구독자/채널에도)
  2) Function URL (텔레그램 웹훅) -> 구독자가 봇에서 극장/영화를 고르는 명령/버튼 처리
  3) 콘솔 테스트 이벤트       -> {"test_notify": true}, {"setup_webhook": "<Function URL>"},
                                 {"setup_commands": true} (명령어 메뉴만 다시 등록)
조회만 합니다 (로그인/예매/결제 없음).

환경변수
  STATE_BUCKET        상태/구독자 파일을 저장할 S3 버킷 (필수)
  TELEGRAM_BOT_TOKEN  텔레그램 봇 토큰 (필수)
  TELEGRAM_CHAT_ID    관리자 chat id - 실패 경고 수신, 최초 실행 시 전체 극장 구독으로 등록
  MOVIE_KEYWORD       특정 영화만 받으려면 제목 일부 (선택)
  FULL_SCAN_SEC       전체 날짜 조회 간격(초). 기본 0 = 매번 전체 조회, 290 = 약 5분마다 (선택)
  FORMAT_CHANNELS     특별관 형식별 채널 "채널:형식[:극장+극장]" 쉼표 구분 (형식 4DX/SCREENX, 극장 기본 0013)
                      예) @yong4dx:4DX,@yongscreenx:SCREENX -> 용산 4DX/SCREENX 새 회차를 각 채널로 (선택)
  PRIORITY_SITES      우선 감시할 극장 (쉼표 구분, 비우면 구독 극장 전체). 예) 0013 (선택)
  LIGHT_CHECK_SECOND  매분 실행 뒤 그 분의 이 초에 LIGHT_SITES 만 한 번 더 확인 (새 날짜/우선 영화 새 날짜만).
                      비우면 끔. 예) 32 (선택)
  LIGHT_SITES         30초 추가 확인 극장 (기본 0013) (선택)
  KOBIS_SCAN_SEC      KOBIS 상영내역 확인 간격(초). 기본 1800, 0 = 끔 (선택)
  KOBIS_DAYS          KOBIS에서 오늘부터 며칠 뒤까지 볼지. 기본 35 (선택)
  KOBIS_NOTIFY        🔮 알림 받을 곳. admin(기본) = 관리자만, subs = 극장 구독자 + 채널 (선택)

S3 파일
  cgv-imax-state.json   이미 본 회차, 추적 중인 극장, 극장별로 본 IMAX 영화, 연속 실패 횟수
  scan.lock             실행 중 표시 (겹침 방지)
  subscribers.json      구독자별 선택 극장/영화 (movies 가 없으면 전체 영화)
"""

import base64
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeout
import hashlib
import hmac
import html
from html.parser import HTMLParser
import re
import json
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone

import boto3
from botocore.exceptions import ClientError, ParamValidationError

# 서울 IMAX 극장 (CGV 특별관 목록 기준)
SEOUL_IMAX = {
    "0013": "용산아이파크몰",
    "0040": "압구정",
    "0059": "영등포타임스퀘어",
    "0074": "왕십리",
    "0199": "천호",
}
SITE_SHORT = {"0013": "용산", "0040": "압구정", "0059": "영등포", "0074": "왕십리", "0199": "천호"}
CO_CD = "A420"
BASE = "https://cgv.co.kr/api/v1/booking"
BOOKING_URL = "https://cgv.co.kr/cnm/movieBook/cinema"


def book_url(site_no, ymd=None, mov=None):
    """예매 페이지를 그 극장/날짜/영화로 바로 여는 주소 (cinema?siteNo=&siteNm=&scnYmd=&movNo=)
    siteNm 이 있어야 극장 버튼이 선택된 상태로 열림"""
    q = {"siteNo": site_no, "siteNm": SEOUL_IMAX.get(site_no, "")}
    if ymd:
        q["scnYmd"] = ymd
    if mov:
        q["movNo"] = mov
    return f"{BOOKING_URL}?{urllib.parse.urlencode(q)}"


MOVIE_BOOK_URL = "https://cgv.co.kr/cnm/movieBook/movie"
SHOW_LINKS_MAX = 40  # 한 메시지에 회차 링크는 이만큼만 (나머지는 시간만)


def show_url(site_no, s):
    """영화별 예매 화면을 그 영화/극장/날짜로 열고 이 회차를 강조해서 보여 주는 주소
    (movie?movNo=&siteNo=&siteNm=&scnYmd=&scnsNo=&scnSseq=). 좌석 화면은 주소로 바로 못 열어서 한 번 더 누르면 됨.
    siteNm 이 없으면 자주 가는 극장이 없는 계정에서 극장이 선택되지 않음"""
    q = {"movNo": mov_no(s), "siteNo": site_no, "siteNm": SEOUL_IMAX.get(site_no, ""), "scnYmd": s["scnYmd"],
         "scnsNo": s.get("scnsNo", ""), "scnSseq": s.get("scnSseq", "")}
    return f"{MOVIE_BOOK_URL}?{urllib.parse.urlencode(q)}"


def link(url, label):
    return f'<a href="{html.escape(url, quote=True)}">{html.escape(label)}</a>'
HEADERS = {
    "User-Agent": "Mozilla/5.0 (personal open-alert script)",
    "Accept": "application/json",
    "Referer": BOOKING_URL,
}
REQUEST_GAP_SEC = 0.3
SEND_WORKERS = 20  # 알림 동시 전송 수
SEND_RATE_PER_SEC = 25  # 텔레그램 봇 전체 제한(초당 약 30통) 아래로 전송 속도 제한
TG_INLINE_WAIT_SEC = 3  # 429 retry_after 가 이 이하면 그 자리에서 기다렸다 한 번 더 보냄, 길면 재전송 대기열로
OUTBOX_KEY = "cgv-outbox.json"  # 실패한 알림 재전송 대기열 (S3)
OUTBOX_MAX_ATTEMPTS = 10
OUTBOX_TTL_SEC = 6 * 3600  # 이보다 오래된 알림은 포기 (예매 오픈 알림이라 늦으면 의미가 줄어듦)
OUTBOX_PER_RUN = 200  # 한 번 실행에서 재전송할 최대 개수 (실행 시간 제한)
PRIO_TIMEOUT_SEC = 6  # 우선 감시(ByMov)는 CGV 쪽이 느릴 때가 있어서 짧게. 실패해도 다음 분에 다시 봄
TRANSIENT_ALERT_RUNS = 3  # 500/타임아웃 같은 일시적 오류는 이만큼 연속일 때만 관리자 알림
MAX_BACKOFF_MIN = 30
LOCK_KEY = "scan.lock"
LOCK_TTL_SEC = 150  # 이보다 오래된 잠금은 비정상 종료로 보고 무시
FULL_SCAN_SEC = int(os.getenv("FULL_SCAN_SEC", "0") or 0)  # 0 = 매번 전체 조회
# 우선 감시 영화: "movNo[:이름],movNo[:이름]" 예) "30001943:어벤져스 둠스데이,30001790:듄-파트 3"
# 매 조회마다 극장별로 이 영화의 IMAX 날짜만 따로 확인(searchSiteScnscYmdListByMov, attrCd=04)하고,
# 새 날짜가 생기면 빠른 조회에서도 그 날짜를 바로 상세 조회함 (이미 다른 IMAX가 있는 날짜여도)
PRIORITY_MOVIES = {}
for _item in os.getenv("PRIORITY_MOVIES", "").split(","):
    _no, _, _nm = _item.strip().partition(":")
    if _no.strip().isdigit():
        PRIORITY_MOVIES[_no.strip()] = _nm.strip() or _no.strip()
# 우선 감시할 극장 (비우면 구독 극장 전체). 예) PRIORITY_SITES=0013
PRIORITY_SITES = {x.strip() for x in os.getenv("PRIORITY_SITES", "").split(",") if x.strip() in SEOUL_IMAX}
# 30초 추가 확인: 매분 실행이 끝난 뒤 그 분의 LIGHT_CHECK_SECOND 초에 LIGHT_SITES 극장만 한 번 더 봄
# (날짜 목록 + 우선 감시 영화 날짜 -> 새로 생긴 날짜만 조회). 비우면 끔. 예) LIGHT_CHECK_SECOND=32
_light = os.getenv("LIGHT_CHECK_SECOND", "").strip()
LIGHT_CHECK_SECOND = int(_light) % 60 if _light.isdigit() else None
LIGHT_SITES = [x.strip() for x in os.getenv("LIGHT_SITES", "0013").split(",") if x.strip() in SEOUL_IMAX]
# 모든 상영관을 알릴 영화 (IMAX 없이 일반관으로만 상영하는 영화 등): "movNo,movNo"
# 이 영화는 IMAX가 아니어도 모든 회차를 알리고, 우선 감시도 IMAX 필터 없이 전체 상영 날짜로 확인함
ALL_FORMAT_MOVIES = {x.strip() for x in os.getenv("ALL_FORMAT_MOVIES", "").split(",") if x.strip().isdigit()}
# 텔레그램 채널에도 알림 (봇이 채널 관리자여야 함). 예) CHANNEL_ID=@cgvimax
CHANNEL_ID = os.getenv("CHANNEL_ID", "").strip()
# 비공개 봇: PUBLIC_BOT=1 이 아니면 관리자(TELEGRAM_CHAT_ID)와 ALLOWED_CHATS(쉼표 구분 chat id)만 봇을 쓰고 알림을 받음
PUBLIC_BOT = os.getenv("PUBLIC_BOT", "0") == "1"
ALLOWED_CHATS = {x.strip() for x in os.getenv("ALLOWED_CHATS", "").split(",") if x.strip()}
PRIVATE_REPLY = "이 봇은 개인용이라 사용할 수 없어요."
CHANNEL_SITES = [x.strip() for x in os.getenv("CHANNEL_SITES", "0013").split(",") if x.strip() in SEOUL_IMAX]
CHANNEL_ALL_FORMAT = os.getenv("CHANNEL_ALL_FORMAT", "0") == "1"  # 1 이면 ALL_FORMAT_MOVIES 일반관 회차도 채널에 보냄
CHANNEL_DATES = os.getenv("CHANNEL_DATES", "0") == "1"  # 1 이면 📅 새 예매 날짜 알림도 채널에 보냄
# 특별관 형식별 채널: "채널:형식[:극장+극장]" 쉼표 구분. 극장 기본은 용산(0013). 형식은 4DX, SCREENX
# 예) FORMAT_CHANNELS=@yong4dx:4DX,@yongscreenx:SCREENX
# 그 채널에는 해당 극장의 그 형식 새 회차만 보냄 (모든 영화). 봇 구독자와 IMAX 채널에는 안 감
FORMATS = ("4DX", "SCREENX")
FORMAT_CHANNELS = []
for _item in os.getenv("FORMAT_CHANNELS", "").split(","):
    _parts = [x.strip() for x in _item.strip().split(":")]
    if len(_parts) >= 2 and _parts[0] and _parts[1].upper() in FORMATS:
        _sites = [x for x in (_parts[2].split("+") if len(_parts) > 2 and _parts[2] else ["0013"])
                  if x in SEOUL_IMAX]
        if _sites:
            FORMAT_CHANNELS.append({"chat": _parts[0], "format": _parts[1].upper(), "sites": _sites})
EXTRA_FORMATS = {}  # 극장 -> 추가로 볼 형식들
for _c in FORMAT_CHANNELS:
    for _no in _c["sites"]:
        EXTRA_FORMATS.setdefault(_no, set()).add(_c["format"])
# 조회를 매분 이 초에 맞춰 시작 (예: 0 -> 매분 00초). 비우면 호출되자마자 조회.
# AWS 스케줄은 초를 지정할 수 없어서, 호출된 뒤 그 초까지 기다렸다가 조회함 (최대 약 1분 대기)
_scan_sec = os.getenv("SCAN_SECOND", "").strip()
SCAN_SECOND = int(_scan_sec) % 60 if _scan_sec.lstrip("-").isdigit() else None
# KOBIS(영화관입장권 통합전산망) 상영내역으로 CGV 예매 오픈 전에 등록된 IMAX 일정을 미리 알림
# 극장이 KOBIS에 스케줄을 먼저 보내는 경우가 있어서, CGV에 아직 없는 IMAX 회차가 보이면 🔮 알림
KOBIS_URL = "https://www.kobis.or.kr/kobis/business/mast/thea/findShowHistorySc.do"
KOBIS_THEA = {  # CGV siteNo -> (KOBIS 영화상영관 코드, KOBIS 상영관명)
    "0013": ("001088", "CGV 용산아이파크몰"),
    "0040": ("001111", "CGV 압구정"),
    "0059": ("001158", "CGV 영등포"),
    "0074": ("001154", "CGV 왕십리"),
    "0199": ("001230", "CGV 천호"),
}
KOBIS_SCAN_SEC = int(os.getenv("KOBIS_SCAN_SEC", "1800") or 0)  # 0 = 끔, 기본 30분마다
KOBIS_DAYS = int(os.getenv("KOBIS_DAYS", "35") or 35)  # 오늘부터 며칠 뒤까지 볼지
KOBIS_NOTIFY = os.getenv("KOBIS_NOTIFY", "admin").strip()  # admin = 관리자만, subs = 구독자/채널에도
STATE_KEY = "cgv-imax-state.json"
SUBS_KEY = "subscribers.json"
STATS_LIST_MAX = 30  # /statss 에 기본으로 보여 줄 구독자 수 (/statss all 은 전부)
STATE_VERSION = 4  # v3: 추적 극장(tracked), v4: 극장별로 본 IMAX 영화(known)
KNOWN_KEEP_DAYS = 60  # 마지막 상영일이 이보다 오래 지난 영화는 잊음 (재개봉하면 다시 '첫 오픈')
KST = timezone(timedelta(hours=9))

ON = "✅"
OFF = "⬜"
ICON_OPEN = "\U0001F3AC"
ICON_STATS = "\U0001F4CA"
ICON_TEST = "\U0001F514"
ICON_WARN = "⚠️"
ICON_DATE = "\U0001F4C5"
ICON_SOON = "\U0001F52E"

s3 = boto3.client("s3")


def now_kst():
    return datetime.now(KST)


def bucket():
    return os.environ["STATE_BUCKET"]


def fmt_time(t):
    t = str(t or "")
    return f"{t[:2]}:{t[2:4]}" if len(t) >= 4 else t


def fmt_date(ymd):
    d = datetime.strptime(ymd, "%Y%m%d")
    return f"{d.month}/{d.day}({'월화수목금토일'[d.weekday()]})"


def site_names(nos):
    return ", ".join(SEOUL_IMAX[n] for n in SEOUL_IMAX if n in nos) or "없음"


def mov_no(s):
    return str(s.get("movNo") or s.get("movNm") or s.get("prodNm") or "")


def mov_name(s):
    return s.get("movNm") or s.get("prodNm") or s.get("expoProdNm") or mov_no(s)


def movie_names(movies):
    """구독자의 movies 값(None = 전체, dict = 고른 영화) 을 글로"""
    if movies is None:
        return "전체 영화"
    return ", ".join(sorted(movies.values())) or "없음 (처음 열리는 영화만)"


# ───────────────────────── 텔레그램 ─────────────────────────
class TelegramError(Exception):
    def __init__(self, code, desc, retry_after=None):
        super().__init__(f"{code} {desc}")
        self.code, self.desc, self.retry_after = code, desc, retry_after


class RateLimiter:
    """여러 스레드가 나눠 쓰는 초당 전송 수 제한 (일정 간격으로 하나씩 통과)"""

    def __init__(self, per_sec):
        self.gap = 1.0 / per_sec
        self.next = 0.0
        self.lock = threading.Lock()

    def wait(self):
        with self.lock:
            now = time.monotonic()
            at = max(now, self.next)
            self.next = at + self.gap
        if at > now:
            time.sleep(at - now)


_send_limiter = RateLimiter(SEND_RATE_PER_SEC)


def _tg_once(method, params):
    token = os.environ["TELEGRAM_BOT_TOKEN"]
    req = urllib.request.Request(
        f"https://api.telegram.org/bot{token}/{method}",
        data=json.dumps(params, ensure_ascii=False).encode("utf-8"),
        headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=15) as res:
            return json.load(res)
    except urllib.error.HTTPError as e:
        desc, retry = "", None
        try:
            body = json.load(e)
            desc = body.get("description", "")
            retry = (body.get("parameters") or {}).get("retry_after")
        except Exception:
            pass
        raise TelegramError(e.code, desc, retry) from None


def tg(method, **params):
    """텔레그램 API 호출. 초당 전송 수를 제한하고, 429 는 retry_after 가 짧으면 기다렸다 한 번 더"""
    if method == "sendMessage":
        _send_limiter.wait()
    try:
        return _tg_once(method, params)
    except TelegramError as e:
        if e.code == 429 and e.retry_after is not None and e.retry_after <= TG_INLINE_WAIT_SEC:
            print(f"텔레그램 429 ({params.get('chat_id')}): {e.retry_after}초 기다렸다 다시 보냄")
            time.sleep(e.retry_after + 0.2)
            return _tg_once(method, params)
        raise


def retryable(err):
    """다시 보내면 될 실패: 텔레그램 429/5xx, 연결 실패·타임아웃. (403 차단, 400 잘못된 요청 등은 아님)"""
    if isinstance(err, TelegramError):
        return err.code == 429 or err.code >= 500
    return isinstance(err, (urllib.error.URLError, TimeoutError, OSError))


def outbox_delay(attempts, err=None):
    """재전송 간격: 30초, 1분, 2분 … 최대 10분 (429 면 retry_after 이상)"""
    delay = min(30 * 2 ** max(0, attempts - 1), 600)
    retry = getattr(err, "retry_after", None)
    return max(delay, (retry or 0) + 1)


_outbox_new = []  # 이번 실행에서 재전송 대기열에 넣을 알림 (run_scan 끝에서 저장)


def queue_retry(job, err):
    chat_id, is_channel, text, extra = job
    now = time.time()
    _outbox_new.append({"chat": chat_id, "channel": is_channel, "text": text, "extra": extra,
                        "attempts": 1, "created": now, "next_at": now + outbox_delay(1, err),
                        "last_error": str(err)[:200]})
    print(f"[재전송 대기] {chat_id}: {err}")


def process_outbox():
    """재전송 대기열 처리 (스캔 잠금 안에서). 이번 실행에서 새로 생긴 실패도 여기서 저장"""
    data, _ = s3_get(OUTBOX_KEY)
    items = (data or {}).get("items", []) if isinstance(data, dict) else []
    changed = bool(_outbox_new)
    items += _outbox_new
    _outbox_new.clear()
    if not items:
        return None
    now = time.time()
    due = [it for it in items if it["next_at"] <= now][:OUTBOX_PER_RUN]
    keep = [it for it in items if it not in due]
    sent = dropped = 0
    channel_drops, blocked = [], []
    if due:
        changed = True
        with ThreadPoolExecutor(max_workers=min(len(due), SEND_WORKERS)) as pool:
            errs = list(pool.map(lambda it: _try(deliver_job, (it["chat"], it["channel"], it["text"],
                                                              it.get("extra") or {})), due))
        for it, err in zip(due, errs):
            if err is None:
                sent += 1
                continue
            it["attempts"] += 1
            it["last_error"] = str(err)[:200]
            too_old = now - it["created"] > OUTBOX_TTL_SEC
            if retryable(err) and it["attempts"] <= OUTBOX_MAX_ATTEMPTS and not too_old:
                it["next_at"] = time.time() + outbox_delay(it["attempts"], err)
                keep.append(it)
                continue
            dropped += 1
            print(f"[재전송 포기] {it['chat']} ({it['attempts'] - 1}번 시도): {err}")
            if it["channel"]:
                channel_drops.append(f"{it['chat']}: {err}")
            elif isinstance(err, TelegramError) and err.code == 403:
                blocked.append(it["chat"])
    expired = [it for it in keep if now - it["created"] > OUTBOX_TTL_SEC]
    if expired:
        changed = True
        dropped += len(expired)
        channel_drops += [f"{it['chat']}: {it.get('last_error', '')} (시간 초과)" for it in expired if it["channel"]]
        keep = [it for it in keep if it not in expired]
    if changed:
        s3_put(OUTBOX_KEY, {"items": keep})
    if blocked:
        update_subs(lambda s: [s.pop(c, None) for c in blocked])
    if channel_drops:
        admin_notify(f"{ICON_WARN} 채널 알림을 끝내 못 보냈어요\n" + "\n".join(f"• {x}"[:300] for x in channel_drops[:10]))
    summary = f"outbox: sent {sent}, waiting {len(keep)}, dropped {dropped}"
    print(summary)
    return summary


def send(chat_id, text, **extra):
    if extra.get("parse_mode") == "HTML":
        plain = html.unescape(re.sub(r"<[^>]+>", "", text))
        print(f"-> {chat_id}: {plain[:200]}")
        try:  # 태그 길이는 텔레그램 글자 수 제한에 안 들어가므로 자르지 않음 (줄 수는 만들 때 제한)
            return tg("sendMessage", chat_id=chat_id, text=text, disable_web_page_preview=True, **extra)
        except TelegramError as e:
            if e.code != 400:
                raise
            print(f"HTML 전송 실패, 일반 글로 다시 보냄: {e.desc}")
            extra.pop("parse_mode")
            text = plain
    else:
        print(f"-> {chat_id}: {text[:200]}")
    return tg("sendMessage", chat_id=chat_id, text=text[:4000],
              disable_web_page_preview=True, **extra)


def build_jobs(targets, new, new_dates, firsts):
    """새 회차 {key: 회차} / 새 날짜 {극장: {날짜: IMAX 여부}} -> 받는 곳별 [(받는 곳, 채널 여부, 글, 추가 옵션)]"""
    jobs = []
    for chat_id, u in targets.items():
        movies = u.get("movies")  # None = 전체 영화
        is_channel = u.get("channel", False)
        fmt = u.get("format")  # 형식 채널 (4DX/SCREENX)
        if fmt:
            mine = [(key_site(k), s) for k, s in new.items()
                    if key_site(k) in u["sites"] and show_format(s) == fmt]
            my_dates = {}
        else:
            mine = [(key_site(k), s) for k, s in new.items()
                    if key_site(k) in u.get("sites", []) and is_base(s)
                    and (movies is None or mov_no(s) in movies or (key_site(k), mov_no(s)) in firsts)
                    and (not is_channel or CHANNEL_ALL_FORMAT or is_imax(s))]
            my_dates = ({no: d for no, d in new_dates.items() if no in u.get("sites", []) and d}
                        if (not is_channel or CHANNEL_DATES) else {})
        if not mine and not my_dates:
            continue
        extra = {}
        if movies is not None:  # 고르지 않은 첫 오픈 영화는 바로 추가할 수 있게 버튼
            add = {mov_no(s): mov_name(s) for site_no, s in mine if mov_no(s) not in movies}
            if add:
                extra["reply_markup"] = {"inline_keyboard": [
                    [{"text": f"➕ {name} 알림 받기"[:60], "callback_data": f"am:{no}"[:64]}]
                    for no, name in sorted(add.items(), key=lambda x: x[1])[:8]]}
        # 채널은 /cinema 안내 없이. 봇 대화방은 시간마다 회차 예매 링크
        foot = {"footer": ""} if is_channel else {"show_links": True}
        if fmt:
            foot["fmt"] = fmt
        if mine and my_dates:
            text = build_date_alert(my_dates, footer=False) + "\n\n" + build_alert(mine, firsts, **foot)
        elif mine:
            text = build_alert(mine, firsts, **foot)
        else:
            text = build_date_alert(my_dates)
        jobs.append((chat_id, is_channel, text, extra))
    admin = str(os.getenv("TELEGRAM_CHAT_ID", ""))
    jobs.sort(key=lambda j: (str(j[0]) != admin, not j[1]))  # 관리자 -> 채널 -> 구독자 순으로 전송 시작
    return jobs


def deliver_job(job):
    chat_id, _, text, extra = job
    send(chat_id, text, parse_mode="HTML", **extra)


def _try(fn, *args):
    """fn 실행. 성공하면 None, 실패하면 예외 객체 (동시 전송 결과 모으기용)"""
    try:
        fn(*args)
        return None
    except Exception as e:
        return e


def admin_notify(text, **extra):
    admin = os.getenv("TELEGRAM_CHAT_ID")
    if admin:
        try:
            send(admin, text, **extra)
        except Exception as e:
            print(f"관리자 알림 실패: {e}")


def admin_notify_html(text):
    admin_notify(text, parse_mode="HTML")


def webhook_secret():
    token = os.environ["TELEGRAM_BOT_TOKEN"]
    return hashlib.sha256(f"cgv-webhook:{token}".encode()).hexdigest()[:48]


# ───────────────────────── S3 ─────────────────────────
def s3_get(key):
    """(dict, etag) 또는 (None, None)"""
    try:
        obj = s3.get_object(Bucket=bucket(), Key=key)
    except s3.exceptions.NoSuchKey:
        return None, None
    return json.loads(obj["Body"].read()), obj.get("ETag")


def s3_put(key, data, etag=None, create_only=False):
    kwargs = dict(Bucket=bucket(), Key=key, ContentType="application/json",
                  Body=json.dumps(data, ensure_ascii=False, indent=1).encode("utf-8"))
    cond = {"IfMatch": etag} if etag else ({"IfNoneMatch": "*"} if create_only else {})
    try:
        s3.put_object(**kwargs, **cond)
    except ParamValidationError:  # 조건부 쓰기를 모르는 오래된 boto3
        s3.put_object(**kwargs)


def default_subs():
    admin = os.getenv("TELEGRAM_CHAT_ID")
    if not admin:
        return {}
    return {str(admin): {"sites": list(SEOUL_IMAX), "name": "관리자",
                         "joined": now_kst().isoformat(timespec="seconds")}}


def load_subs():
    data, etag = s3_get(SUBS_KEY)
    if data is None:
        return default_subs(), None
    return data.get("subs", {}), etag


def update_subs(fn):
    """구독자 파일을 읽고 fn(subs) 로 수정해 저장. 동시 수정 시 재시도."""
    for _ in range(4):
        subs, etag = load_subs()
        result = fn(subs)
        try:
            s3_put(SUBS_KEY, {"v": 1, "subs": subs}, etag=etag, create_only=etag is None)
            return subs, result
        except ClientError as e:
            if e.response.get("Error", {}).get("Code") in ("PreconditionFailed", "ConditionalRequestConflict"):
                time.sleep(0.2)
                continue
            raise
    raise RuntimeError("구독자 파일 저장 충돌")


# ───────────────────────── 봇 (웹훅) ─────────────────────────
HELP = ("CGV 서울 IMAX 예매 오픈 알리미예요.\n"
        "선택한 극장에 새 IMAX 회차가 열리면 1~2분 안에 알려드려요.\n"
        "처음으로 IMAX 예매가 열린 영화는 영화 선택과 상관없이 알려드려요.\n"
        "극장에 새 예매 날짜가 열려도 알려드려요.\n\n"
        "/cinema - 알림 받을 극장 고르기\n"
        "/movies - 알림 받을 영화 고르기\n"
        "/status - 지금 설정 보기\n"
        "/stop - 알림 끄기")
FIRST_NOTE = "처음으로 IMAX 예매가 열리는 영화는 항상 알려드려요."


def keyboard(selected):
    rows = [[{"text": f"{ON if no in selected else OFF} {name}", "callback_data": f"t:{no}"}]
            for no, name in SEOUL_IMAX.items()]
    rows.append([{"text": "전체 선택", "callback_data": "all"},
                 {"text": "전체 해제", "callback_data": "none"}])
    rows.append([{"text": "완료", "callback_data": "done"}])
    return {"inline_keyboard": rows}


def settings_text(selected):
    return ("알림 받을 극장을 눌러서 켜고 끄세요.\n"
            f"현재: {site_names(selected)}")


def current_movies():
    """지금 서울 IMAX 극장에서 예매가 열려 있는 IMAX 영화 {movNo: 이름}"""
    today = now_kst().strftime("%Y%m%d")
    out = {}
    for by_mov in load_state()["known"].values():
        for no, (name, last) in by_mov.items():
            if last >= today:
                out[no] = name
    return out


def movie_keyboard(movies, showing):
    """movies: None = 전체 영화, dict = 고른 영화. showing: 지금 열린 IMAX 영화"""
    listed = dict(showing)
    listed.update(movies or {})  # 골랐지만 지금은 상영이 없는 영화도 끌 수 있게
    rows = [[{"text": f"{ON if movies is None else OFF} 전체 영화 (새로 열리는 영화 포함)",
              "callback_data": "ma"}]]
    for no, name in sorted(listed.items(), key=lambda x: x[1])[:40]:
        mark = ON if movies is not None and no in movies else OFF
        tail = "" if no in showing else " (상영 없음)"
        rows.append([{"text": f"{mark} {name}{tail}"[:60], "callback_data": f"m:{no}"[:64]}])
    rows.append([{"text": "완료", "callback_data": "mdone"}])
    return {"inline_keyboard": rows}


def movies_text(movies, showing):
    head = ("알림 받을 영화를 고르세요. 영화를 하나라도 고르면 고른 영화만 알려드려요.\n"
            if showing or movies else "아직 확인된 IMAX 영화가 없어요.\n")
    return f"{head}현재: {movie_names(movies)}\n{FIRST_NOTE}"


def status_text(entry):
    return (f"극장: {site_names(entry.get('sites', []))}\n"
            f"영화: {movie_names(entry.get('movies'))}\n{FIRST_NOTE}\n"
            "변경: /cinema (극장), /movies (영화)")


def is_admin_chat(chat_id):
    admin = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    return bool(admin) and str(chat_id) == admin


def channel_counts():
    """봇이 관리자로 있는 공개 채널의 구독자 수 [(채널, 수 또는 None)]"""
    chats = ([CHANNEL_ID] if CHANNEL_ID else []) + [c["chat"] for c in FORMAT_CHANNELS]
    out = []
    for c in dict.fromkeys(chats):
        try:
            out.append((c, tg("getChatMemberCount", chat_id=c).get("result")))
        except Exception as e:
            print(f"채널 인원 조회 실패 {c}: {e}")
            out.append((c, None))
    return out


def _sub_line(i, chat_id, e):
    who = e.get("name") or "이름 없음"
    if e.get("user"):
        who += f" @{e['user']}"
    sites = "·".join(SITE_SHORT.get(n, n) for n in SEOUL_IMAX if n in e.get("sites", [])) or "극장 없음"
    movies = e.get("movies")
    mv = "전체 영화" if movies is None else (f"영화 {len(movies)}개" if movies else "첫 오픈만")
    joined = (e.get("joined") or "")[5:10].replace("-", "/")
    return f"{i}. {who} ({chat_id})\n    {sites} · {mv}" + (f" · {joined} 가입" if joined else "")


def stats_messages(subs, show_all=False, channels=()):
    """관리자 /statss 응답 (4000자 단위로 나눈 메시지 목록)"""
    now = now_kst()
    week_ago = (now - timedelta(days=7)).isoformat()
    total = len(subs)
    lines = [f"{ICON_STATS} 봇 구독자 {total}명 ({now:%m/%d %H:%M})", ""]
    lines.append("극장별")
    for no, name in SEOUL_IMAX.items():
        lines.append(f"• {name} {sum(1 for e in subs.values() if no in e.get('sites', []))}")
    all_mv = sum(1 for e in subs.values() if e.get("movies") is None)
    lines.append(f"\n영화: 전체 {all_mv} · 고른 영화 {total - all_mv}")
    lines.append(f"최근 7일 가입 {sum(1 for e in subs.values() if (e.get('joined') or '') >= week_ago)}")
    if channels:
        lines.append("\n채널 구독자")
        lines += [f"• {c} {'확인 실패' if n is None else f'{n}명'}" for c, n in channels]
    ordered = sorted(subs.items(), key=lambda kv: kv[1].get("joined") or "", reverse=True)
    if not show_all and len(ordered) > STATS_LIST_MAX:
        lines.append(f"\n최근 가입 {STATS_LIST_MAX}명 (전체 목록: /statss all)")
        ordered = ordered[:STATS_LIST_MAX]
    elif ordered:
        lines.append("\n구독자 목록 (최근 가입순)")
    lines += [_sub_line(i, cid, e) for i, (cid, e) in enumerate(ordered, 1)]

    msgs, cur = [], ""
    for line in lines:
        if len(cur) + len(line) + 1 > 4000:
            msgs.append(cur.rstrip())
            cur = ""
        cur += line + "\n"
    if cur.strip():
        msgs.append(cur.rstrip())
    return msgs


def handle_message(msg):
    chat_id = str(msg["chat"]["id"])
    text = (msg.get("text") or "").strip()
    parts = text.split()
    cmd = parts[0].split("@")[0].lower() if parts else ""
    if cmd == "/statss" and is_admin_chat(chat_id):  # 관리자 전용. 다른 사람에겐 모르는 명령처럼 도움말
        subs, _ = load_subs()
        show_all = len(parts) > 1 and parts[1].lower() == "all"
        for m in stats_messages(subs, show_all, channel_counts()):
            send(chat_id, m)
        return
    subs, _ = load_subs()
    entry = subs.get(chat_id, {})
    mine = entry.get("sites", [])

    if cmd in ("/start", "/cinema", "/settings"):  # /settings 는 예전 이름 (계속 동작)
        if cmd == "/start":
            send(chat_id, HELP)
        send(chat_id, settings_text(mine), reply_markup=keyboard(mine))
    elif cmd == "/movies":
        showing = current_movies()
        movies = entry.get("movies")
        send(chat_id, movies_text(movies, showing), reply_markup=movie_keyboard(movies, showing))
    elif cmd == "/status":
        send(chat_id, status_text(entry))
    elif cmd == "/stop":
        update_subs(lambda s: s.pop(chat_id, None))
        send(chat_id, "알림을 껐어요. 다시 받으려면 /start 를 눌러 주세요.")
    else:
        send(chat_id, HELP)


def _edit(chat_id, message_id, **params):
    try:
        tg("editMessageText", chat_id=chat_id, message_id=message_id, **params)
    except TelegramError as e:
        if "not modified" not in e.desc:
            raise


def handle_callback(cb):
    chat_id = str(cb["message"]["chat"]["id"])
    message_id = cb["message"]["message_id"]
    data = cb.get("data", "")
    who = cb.get("from", {}).get("first_name", "")
    showing = None
    if data == "ma" or data.startswith("m:") or data.startswith("am:"):
        showing = current_movies()

    username = cb.get("from", {}).get("username")

    def new_entry():
        return {"sites": [], "name": who, "joined": now_kst().isoformat(timespec="seconds")}

    def touch(entry):  # /statss 에 보이는 이름을 최신으로
        if who:
            entry["name"] = who
        if username:
            entry["user"] = username
        else:
            entry.pop("user", None)

    def keep(subs, entry):
        touch(entry)
        if entry["sites"] or entry.get("movies") is not None:
            subs[chat_id] = entry
        else:
            subs.pop(chat_id, None)

    def apply_sites(subs):
        entry = subs.get(chat_id) or new_entry()
        sites = set(entry["sites"])
        note = ""
        if data.startswith("t:") and data[2:] in SEOUL_IMAX:
            no = data[2:]
            if no in sites:
                sites.discard(no)
                note = f"{SEOUL_IMAX[no]} 알림 끔"
            else:
                sites.add(no)
                note = f"{SEOUL_IMAX[no]} 알림 켬"
        elif data == "all":
            sites, note = set(SEOUL_IMAX), "전체 선택"
        elif data == "none":
            sites, note = set(), "전체 해제"
        entry["sites"] = [n for n in SEOUL_IMAX if n in sites]
        keep(subs, entry)
        return entry["sites"], note

    def apply_movies(subs):
        entry = subs.get(chat_id) or new_entry()
        movies = entry.get("movies")
        note = ""
        if data == "ma":
            movies, note = None, "전체 영화 알림"
        else:
            no = data.split(":", 1)[1]
            name = (showing or {}).get(no) or (movies or {}).get(no) or no
            if data.startswith("am:"):  # 알림 메시지의 '이 영화 알림 받기' 버튼
                if movies is None:
                    note = "이미 전체 영화 알림을 받고 있어요"
                else:
                    movies = {**movies, no: name}
                    note = f"{name} 알림 켬"
            elif movies is None:  # 전체 -> 이 영화만
                movies, note = {no: name}, f"{name}만 알림"
            elif no in movies:
                movies = {k: v for k, v in movies.items() if k != no}
                note = f"{name} 알림 끔"
            else:
                movies = {**movies, no: name}
                note = f"{name} 알림 켬"
        if movies is None:
            entry.pop("movies", None)
        else:
            entry["movies"] = movies
        keep(subs, entry)
        return entry.get("movies"), note

    if data in ("done", "mdone"):
        subs, _ = load_subs()
        entry = subs.get(chat_id, {})
        tg("answerCallbackQuery", callback_query_id=cb["id"])
        if not entry.get("sites"):
            text = "선택한 극장이 없어서 알림이 오지 않아요. /cinema 로 다시 고를 수 있어요."
        elif data == "done":
            text = (f"설정 완료! 알림 받는 극장: {site_names(entry['sites'])}\n"
                    f"영화: {movie_names(entry.get('movies'))} (변경: /movies)\n"
                    "새 IMAX 회차가 열리면 알려드릴게요. 극장 변경: /cinema")
        else:
            text = f"설정 완료!\n{status_text(entry)}"
        _edit(chat_id, message_id, text=text)
        return

    if data.startswith("am:"):
        _, (movies, note) = update_subs(apply_movies)
        tg("answerCallbackQuery", callback_query_id=cb["id"], text=note)
        # 누른 버튼만 알림 메시지에서 지움
        rows = (cb["message"].get("reply_markup") or {}).get("inline_keyboard", [])
        rows = [r for r in rows if not any(b.get("callback_data") == data for b in r)]
        try:
            tg("editMessageReplyMarkup", chat_id=chat_id, message_id=message_id,
               reply_markup={"inline_keyboard": rows})
        except TelegramError as e:
            if "not modified" not in e.desc:
                raise
        return

    if data == "ma" or data.startswith("m:"):
        _, (movies, note) = update_subs(apply_movies)
        tg("answerCallbackQuery", callback_query_id=cb["id"], text=note)
        _edit(chat_id, message_id, text=movies_text(movies, showing),
              reply_markup=movie_keyboard(movies, showing))
        return

    _, (mine, note) = update_subs(apply_sites)
    tg("answerCallbackQuery", callback_query_id=cb["id"], text=note)
    _edit(chat_id, message_id, text=settings_text(mine), reply_markup=keyboard(mine))


def allowed_chat(chat_id):
    chat_id = str(chat_id)
    return PUBLIC_BOT or is_admin_chat(chat_id) or chat_id in ALLOWED_CHATS


def allowed_subs(subs):
    return {k: v for k, v in subs.items() if allowed_chat(k)}


def prune_subs():
    """비공개 모드에서 허용되지 않은 구독자를 구독자 파일에서 지움"""
    def fn(subs):
        gone = [k for k in subs if not allowed_chat(k)]
        names = [f"{subs[k].get('name') or '이름 없음'} ({k})" for k in gone]
        for k in gone:
            subs.pop(k)
        return names
    _, removed = update_subs(fn)
    return removed


def reject(update):
    """허용되지 않은 사람: 구독 정보를 지우고 짧게 안내 (알림은 이미 안 감)"""
    if "callback_query" in update:
        cb = update["callback_query"]
        chat_id = str(cb["message"]["chat"]["id"])
        tg("answerCallbackQuery", callback_query_id=cb["id"], text=PRIVATE_REPLY)
    else:
        msg = update["message"]
        chat_id = str(msg["chat"]["id"])
        if msg["chat"].get("type", "private") != "private":
            return  # 그룹에 초대된 경우 조용히 무시
        send(chat_id, PRIVATE_REPLY)
    subs, _ = load_subs()
    if chat_id in subs:
        update_subs(lambda s: s.pop(chat_id, None))
    print(f"비공개 봇: {chat_id} 거절")


def handle_webhook(event):
    headers = {k.lower(): v for k, v in (event.get("headers") or {}).items()}
    if not hmac.compare_digest(headers.get("x-telegram-bot-api-secret-token", ""), webhook_secret()):
        return {"statusCode": 403, "body": "forbidden"}
    body = event.get("body") or "{}"
    if event.get("isBase64Encoded"):
        body = base64.b64decode(body).decode("utf-8")
    update = json.loads(body)
    try:
        chat = ((update.get("callback_query") or {}).get("message") or update.get("message") or {}).get("chat")
        if chat is not None and not allowed_chat(chat["id"]):
            reject(update)
        elif "callback_query" in update:
            handle_callback(update["callback_query"])
        elif "message" in update:
            handle_message(update["message"])
    except Exception as e:  # 텔레그램이 같은 업데이트를 계속 재전송하지 않도록 200 응답
        print(f"웹훅 처리 실패: {e}")
    return {"statusCode": 200, "body": "ok"}


def setup_webhook(url):
    r1 = tg("setWebhook", url=url, secret_token=webhook_secret(),
            allowed_updates=["message", "callback_query"], drop_pending_updates=True)
    return {"setWebhook": r1, **setup_commands()}


BOT_COMMANDS = [
    {"command": "cinema", "description": "알림 받을 극장 고르기"},
    {"command": "movies", "description": "알림 받을 영화 고르기"},
    {"command": "status", "description": "지금 설정 보기"},
    {"command": "stop", "description": "알림 끄기"},
]


def setup_commands():
    """명령어 메뉴 등록. 모두에게는 기본 목록, 관리자 대화방에만 /statss 추가"""
    out = {"setMyCommands": tg("setMyCommands", commands=BOT_COMMANDS)}
    admin = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if admin:
        out["setMyCommands(admin)"] = tg(
            "setMyCommands", scope={"type": "chat", "chat_id": admin},
            commands=BOT_COMMANDS + [{"command": "statss", "description": "구독자 목록 (관리자)"}])
    return out


# ───────────────────────── CGV 조회 ─────────────────────────
API_DESC = {
    "searchSiteScnscYmdListBySite": "날짜 목록",
    "searchSiteScnscYmdListByMov": "우선 영화 IMAX 날짜",
    "searchMovScnInfo": "상영 회차",
}


class ApiError(Exception):
    """CGV API 요청 실패. 어느 API, 어떤 파라미터, HTTP 코드, 이유를 담음"""

    def __init__(self, api, params, status, reason):
        self.api, self.params, self.status, self.reason = api, params, status, reason
        super().__init__(self.describe())

    def describe(self):
        where = " ".join(f"{k}={v}" for k, v in self.params.items() if k in ("siteNo", "scnYmd"))
        code = f"HTTP {self.status}" if self.status else "연결 실패"
        return f"{self.api}({API_DESC.get(self.api, '')}) {where} -> {code} {self.reason}".strip()

    def short(self):
        """관리자 알림용 한 줄"""
        day = self.params.get("scnYmd")
        what = API_DESC.get(self.api, self.api) + (f" {fmt_date(day)}" if day else "")
        code = f"HTTP {self.status}" if self.status else "연결 실패"
        return f"{self.api} ({what}) -> {code} {self.reason}".strip()


def get_json(path, _timeout=15, **params):
    url = f"{BASE}/{path}?" + urllib.parse.urlencode({"coCd": CO_CD, **params})
    req = urllib.request.Request(url, headers=HEADERS)
    try:
        with urllib.request.urlopen(req, timeout=_timeout) as res:
            raw = res.read()
    except urllib.error.HTTPError as e:
        try:
            page = e.read(4000).decode("utf-8", "ignore")
        except Exception:
            page = ""
        reason = str(e.reason or "")
        if "이용이 제한" in page:
            reason += " (CGV 차단 페이지)"
        raise ApiError(path, params, e.code, reason) from None
    except (urllib.error.URLError, OSError) as e:  # 타임아웃, DNS, 연결 끊김
        raise ApiError(path, params, None, str(getattr(e, "reason", e))) from None
    try:
        body = json.loads(raw)
    except ValueError:
        raise ApiError(path, params, 200, "JSON이 아닌 응답 (차단 페이지일 수 있음)") from None
    if body.get("statusCode") != 0:
        raise ApiError(path, params, 200,
                       f"statusCode {body.get('statusCode')}: {body.get('statusMessage')}")
    return body.get("data") or []


def is_imax(s):
    hall = " ".join(str(s.get(k) or "") for k in
                    ("scnsNm", "expoScnsNm", "tcscnsGradNm", "movkndDsplNm")).lower()
    return "imax" in hall or "아이맥스" in hall


def show_format(s):
    """특별관 상영 형식: 상영 형식(movkndDsplNm) 기준. 예) '4DX 2D', 'ULTRA 4DX 2D' -> 4DX,
    'SCREENX 2D' -> SCREENX. 4DX/SCREENX 관이라도 일반 2D 상영이면 None"""
    kind = str(s.get("movkndDsplNm") or "").upper().replace(" ", "")
    if "4DX" in kind:
        return "4DX"
    if "SCREENX" in kind:
        return "SCREENX"
    return None


def is_base(s):
    """봇 구독자/IMAX 채널이 받는 회차: IMAX + ALL_FORMAT_MOVIES 영화의 모든 회차"""
    return is_imax(s) or str(s.get("movNo") or "") in ALL_FORMAT_MOVIES


def is_target(s, movie_kw, site_no=None):
    """알릴 회차: 기본(is_base) + 형식 채널이 있는 극장의 4DX/SCREENX 회차"""
    movie = " ".join(str(s.get(k) or "") for k in ("movNm", "prodNm", "expoProdNm")).lower()
    extra = site_no is not None and show_format(s) in EXTRA_FORMATS.get(site_no, ())
    return (is_base(s) or extra) and (not movie_kw or movie_kw.lower() in movie)


def fmt_pair(site_no, s):
    """형식 채널 기준선 키 '극장:형식' (IMAX/기본 회차면 None)"""
    f = show_format(s)
    return f"{site_no}:{f}" if f and f in EXTRA_FORMATS.get(site_no, ()) and not is_base(s) else None


def hall_label(s):
    """일반관 회차 표시용: 2D / 4DX / SCREENX 등"""
    return str(s.get("movkndDsplNm") or s.get("scnsNm") or "일반").strip()


def show_key(site_no, s):
    return f"{s['scnYmd']}|{site_no}|{s['scnsNo']}|{s['scnSseq']}|{s.get('scnsrtTm')}"


def key_site(key):
    return key.split("|")[1]


def priority_dates(site_no, today):
    """우선 감시 영화별 IMAX 날짜 {movNo: set(날짜)}, 실패한 영화는 오류 목록으로"""
    now, errs = {}, []
    if PRIORITY_SITES and site_no not in PRIORITY_SITES:
        return now, errs
    for mov in PRIORITY_MOVIES:
        time.sleep(REQUEST_GAP_SEC)
        try:
            if mov in ALL_FORMAT_MOVIES:  # 모든 상영관: 형식 필터 없이 상영 날짜 전체
                rows = get_json("searchSiteScnscYmdListByMov", _timeout=PRIO_TIMEOUT_SEC,
                                siteNo=site_no, movNo=mov)
            else:
                rows = get_json("searchSiteScnscYmdListByMov", _timeout=PRIO_TIMEOUT_SEC,
                                siteNo=site_no, movNo=mov, div="CUST_EXPO_MOVTYP_CD", attrCd="04")
            now[mov] = {r["scnYmd"] for r in rows if r.get("scnYmd", "") >= today}
        except Exception as e:  # 우선 감시가 실패해도 극장 조회는 계속
            errs.append(e)
    return now, errs


def next_day(ymd):
    return (datetime.strptime(ymd, "%Y%m%d") + timedelta(days=1)).strftime("%Y%m%d")


def scan_site(site_no, today, movie_kw, skip_dates=(), prio_prev=None, prev_dates=None, on_day=None,
              frontier=None):
    """skip_dates 에 있는 날짜는 건너뜀. 단 우선 감시 영화의 새 IMAX 날짜는 항상 조회.
    frontier: 이 극장에 IMAX 가 열린 마지막 날짜. 그 다음 날은 날짜 목록에 없어도 미리 조회하고,
    그 뒤 날짜들을 앞 날짜보다 먼저 조회 (다음 예매 오픈은 마지막 오픈일 다음 날일 가능성이 가장 높음)
    (찾은 회차, 확인한 날짜, IMAX가 있는 날짜, 우선 영화 IMAX 날짜, 우선 영화 새 날짜, 우선 감시 오류) 반환"""
    found, imax_dates, real_imax = {}, set(), set()  # imax_dates: 알릴 회차가 있는 날짜 (빠른 조회 건너뛰기용)

    def fetch_day(ymd, probe=False):
        time.sleep(REQUEST_GAP_SEC)
        day = {}
        rows = get_json("searchMovScnInfo", siteNo=site_no, scnYmd=ymd, rtctlScopCd="08")
        if probe and not rows:
            return 0  # 아직 안 열린 날 (빈 목록) -> 새 날짜로 보지 않음
        for s in rows:
            if is_target(s, movie_kw, site_no):
                day[show_key(site_no, s)] = s
                if is_base(s):  # 4DX/SCREENX 는 건너뛰기 기준에 넣지 않음 (IMAX 감지 속도 유지)
                    imax_dates.add(ymd)
                if is_imax(s):
                    real_imax.add(ymd)
        found.update(day)
        if on_day:  # 날짜 하나 끝날 때마다 바로 알림 판단/전송 (조회 전체가 끝나길 기다리지 않음)
            try:
                on_day(site_no, ymd, day)
            except Exception as e:
                print(f"[즉시 알림 오류] {SEOUL_IMAX[site_no]} {ymd} | {type(e).__name__}: {e}")
        return len(rows)

    # 우선 감시(ByMov)는 별도 스레드에서 동시에: CGV 쪽에서 느려도 날짜 조회가 기다리지 않음
    prio_pool = ThreadPoolExecutor(max_workers=1)
    prio_future = prio_pool.submit(priority_dates, site_no, today)
    prio_pool.shutdown(wait=False)
    dates = [d["scnYmd"] for d in get_json("searchSiteScnscYmdListBySite", siteNo=site_no)
             if d["scnYmd"] >= today]
    # 조회 순서: 1) 극장에 새로 열린 날짜 2) 마지막 IMAX 오픈일 다음 날 (목록에 없어도) 3) 우선 감시 영화의 새 날짜
    #           4) 마지막 IMAX 오픈일 이후 날짜 5) 나머지 앞 날짜 (예매 오픈을 가장 빨리 알리려고)
    checked = sorted(d for d in dates if d not in skip_dates)
    if frontier:
        checked = [d for d in checked if d > frontier] + [d for d in checked if d <= frontier]
    new_first = [d for d in checked if prev_dates is not None and d not in prev_dates]
    done = set()

    def fetch_all(days):
        for ymd in days:
            if ymd not in done:
                done.add(ymd)
                fetch_day(ymd)

    def prio_diff(prio_now):
        diff = {}
        for mov, ds in prio_now.items():
            if prio_prev is None or mov not in prio_prev:
                continue  # 처음 감시하는 영화/극장: 기준선만 저장
            added = ds - set(prio_prev[mov])
            if added:
                diff[mov] = added
        return diff

    fetch_all(new_first)
    probe = next_day(frontier) if frontier else None
    if probe and probe >= today and probe not in dates and probe not in done:
        done.add(probe)
        if fetch_day(probe, probe=True):  # 날짜 목록보다 회차가 먼저 열린 경우: 열린 날짜로 기록
            dates.append(probe)
    # 우선 감시 결과가 오면 (기다리지 않고 날짜마다 확인) 그 영화의 새 날짜를 다음 순서로 끼워 넣음
    prio = {"done": False}

    def take_prio():
        prio["now"], prio["errs"] = prio_future.result()
        prio["new"] = prio_diff(prio["now"])
        prio["done"] = True
        fetch_all(sorted(set().union(*prio["new"].values())) if prio["new"] else [])  # 건너뛴 날이어도 바로 조회

    for ymd in checked:
        if not prio["done"] and prio_future.done():
            take_prio()
        fetch_all([ymd])
    if not prio["done"]:
        take_prio()
    prio_now, prio_errs, prio_new = prio["now"], prio["errs"], prio["new"]
    return found, set(dates), imax_dates, prio_now, prio_new, prio_errs, real_imax


# ───────────────────────── KOBIS 상영내역 (예매 전 일정) ─────────────────────────
class KobisError(Exception):
    pass


class _ShowTableParser(HTMLParser):
    """KOBIS 상영내역 표 -> [(날짜, 상영관, 칸 텍스트, 빨간색 여부)]
    표 구조: <td class=tac rowspan=N>2026-12-21</td><td class=tac>IMAX관</td><td class=left>회차</td>...
    같은 날짜의 두 번째 상영관부터는 날짜 칸이 없음. 판매 기록 없는(스케줄로만 온) 회차는 <font color=red>"""

    def __init__(self):
        super().__init__()
        self.cells, self.rows = None, []
        self.cell = None  # 지금 읽는 td: [class, 텍스트 조각, 빨간색]
        self.date = self.hall = None

    def handle_starttag(self, tag, attrs):
        a = dict(attrs)
        if tag == "table":
            self.date = self.hall = None
        elif tag == "tr":
            self.cells = []
        elif tag == "td" and self.cells is not None:
            self.cell = [a.get("class") or "", [], False]
        elif self.cell is not None:
            if tag == "br":
                self.cell[1].append("\n")
            elif tag == "font" and "red" in (a.get("color") or "").lower():
                self.cell[2] = True

    def handle_endtag(self, tag):
        if tag == "td" and self.cell is not None:
            self.cells.append((self.cell[0], "".join(self.cell[1]).strip(), self.cell[2]))
            self.cell = None
        elif tag == "tr" and self.cells is not None:
            self._row(self.cells)
            self.cells = None

    def handle_data(self, data):
        if self.cell is not None:
            self.cell[1].append(data)

    def _row(self, cells):
        tac = [t for c, t, _ in cells if "tac" in c]
        if tac and re.fullmatch(r"\d{4}-\d{2}-\d{2}", tac[0]):
            self.date = tac[0].replace("-", "")
            tac = tac[1:]
        if tac:
            self.hall = tac[0]
        if not self.date:
            return
        for c, text, red in cells:
            if "left" in c and text:
                self.rows.append((self.date, self.hall or "", text, red))


def parse_kobis(page):
    """상영내역 HTML -> [{ymd, hhmm, title, movie, fmt, hall, red}]"""
    p = _ShowTableParser()
    p.feed(page)
    shows = []
    for ymd, hall, text, red in p.rows:
        lines = [x.strip() for x in text.split("\n") if x.strip()]
        m = re.match(r"(\d{1,2}):(\d{2})", lines[0]) if lines else None
        if not m or len(lines) < 2:
            continue
        title = " ".join(lines[1:])
        f = re.search(r"\(([^()]*)\)\s*$", title)
        fmt = f.group(1).strip() if f else ""
        movie = title[:f.start()].strip() if f else title
        shows.append({"ymd": ymd, "hhmm": f"{int(m.group(1)):02d}{m.group(2)}", "title": title,
                      "movie": movie, "fmt": fmt, "hall": hall, "red": red})
    return shows


def kobis_is_imax(show):
    return "imax" in show["fmt"].lower()


def fetch_kobis(site_no, start, end):
    """극장 하나의 상영내역 (start~end, YYYYMMDD). 토큰/쿠키 없이 폼 POST 한 번"""
    cd, nm = KOBIS_THEA[site_no]
    form = {"theaCd": cd, "theaArea": "Y",
            "showStartDt": f"{start[:4]}-{start[4:6]}-{start[6:]}",
            "showEndDt": f"{end[:4]}-{end[4:6]}-{end[6:]}",
            "sWideareaCd": "", "sBasareaCd": "", "sTheaCd": "", "choice": "2", "sTheaNm": nm}
    req = urllib.request.Request(KOBIS_URL, data=urllib.parse.urlencode(form).encode(), headers={
        "User-Agent": HEADERS["User-Agent"], "Content-Type": "application/x-www-form-urlencoded",
        "Referer": KOBIS_URL})
    try:
        with urllib.request.urlopen(req, timeout=20) as res:
            page = res.read().decode(res.headers.get_content_charset() or "utf-8", "ignore")
    except urllib.error.HTTPError as e:
        raise KobisError(f"KOBIS 상영내역 {nm} -> HTTP {e.code} {e.reason}") from None
    except (urllib.error.URLError, OSError) as e:
        raise KobisError(f"KOBIS 상영내역 {nm} -> 연결 실패 {getattr(e, 'reason', e)}") from None
    if "상영일자" not in page:
        raise KobisError(f"KOBIS 상영내역 {nm} -> 상영 내역 표가 없는 응답 (필수값 누락 등)")
    return parse_kobis(page)


def kobis_key(s):
    return f"{s['ymd']}|{s['hhmm']}|{s['title']}"


def build_soon_alert(by_site):
    """by_site: {극장: [KOBIS 회차]} - CGV 예매 전 등록된 IMAX 일정"""
    lines = []
    for no in SEOUL_IMAX:
        if no not in by_site:
            continue
        lines.append(f"[{html.escape(SEOUL_IMAX[no])}]")
        grouped = {}
        for s in sorted(by_site[no], key=lambda x: (x["ymd"], x["hhmm"])):
            grouped.setdefault((s["ymd"], s["movie"]), []).append(fmt_time(s["hhmm"]))
        for (ymd, movie), times in grouped.items():
            lines.append(f"• {link(book_url(no, ymd), fmt_date(ymd))} {html.escape(movie)}: "
                         f"{html.escape(', '.join(times))}")
    more = f"\n… 외 {len(lines) - 40}줄" if len(lines) > 40 else ""
    return (f"{ICON_SOON} IMAX 일정 등록 (CGV 예매 전)\n" + "\n".join(lines[:40]) + more
            + "\n\n영화관입장권 통합전산망(KOBIS)에 먼저 올라온 일정이에요. "
              "CGV 예매가 열리면 🎬 알림이 와요. 시간은 바뀔 수 있어요.")


def kobis_due(st, full):
    """KOBIS 조회 시점: KOBIS_SCAN_SEC 가 지났고 이번이 CGV 전체 조회일 때
    (빠른 조회는 이미 IMAX가 있는 날짜를 건너뛰어서 CGV에 막 열린 회차를 모를 수 있음)"""
    return KOBIS_SCAN_SEC > 0 and full and time.time() - st["kobis_at"] >= KOBIS_SCAN_SEC


def kobis_site(no, today):
    """극장 하나의 KOBIS IMAX 회차 (CGV 조회와 동시에 별도 스레드에서 실행). 오늘 이미 시작한 회차는 뺌"""
    end = (now_kst() + timedelta(days=KOBIS_DAYS)).strftime("%Y%m%d")
    hhmm = now_kst().strftime("%H%M")
    return [s for s in fetch_kobis(no, today, end) if kobis_is_imax(s) and s["ymd"] >= today
            and not (s["ymd"] == today and s["hhmm"] < hhmm)]


def kobis_cgv_site(no, today):
    """구독자가 없는 극장: KOBIS 와 비교할 CGV 예매 날짜만 (극장당 1번)"""
    return {d["scnYmd"] for d in get_json("searchSiteScnscYmdListBySite", siteNo=no) if d["scnYmd"] >= today}


def cgv_imax_times(no, ymd):
    """CGV 그 날짜의 IMAX 회차 시작 시각들"""
    time.sleep(REQUEST_GAP_SEC)
    return {str(x.get("scnsrtTm")) for x in get_json("searchMovScnInfo", siteNo=no, scnYmd=ymd, rtctlScopCd="08")
            if is_imax(x)}


def scan_kobis(st, results, sites, other_dates, cgv):
    """CGV 조회를 반영한 뒤 호출. CGV에 아직 없는 새 IMAX 회차를 {극장: [회차]} 로 돌려줌.
    results:     {극장: KOBIS 회차 목록 또는 예외}
    sites:       이번에 CGV 전체 조회가 성공한 극장 -> cgv 와 시각까지 비교
    cgv:         이번 전체 조회에서 찾은 CGV IMAX 회차 {(날짜, 극장, 시작시각)} (4DX/SCREENX 는 빼고)
    other_dates: 구독자가 없는 극장 {극장: CGV 예매 날짜 set 또는 예외}
                 -> 열리지 않은 날짜면 예매 전. 열린 날짜의 새 KOBIS 회차만 그 날짜 회차를 CGV에서 확인
    처음 보는 극장은 기준선만 저장하고, 그때 CGV에 없는 회차는 baseline 으로 따로 돌려줌"""
    new, baseline, errs = {}, {}, []
    for no in SEOUL_IMAX:
        if no not in results:
            continue
        shows = results[no]
        if isinstance(shows, Exception):
            errs.append(f"{SEOUL_IMAX[no]}: {shows}")
            print(f"[KOBIS 오류] {SEOUL_IMAX[no]} | {shows}")
            continue
        prev = st["kobis"].get(no)
        try:
            if no in sites:
                pending = [s for s in shows if (s["ymd"], no, s["hhmm"]) not in cgv]
            elif no in other_dates and not isinstance(other_dates[no], Exception):
                opened, times, pending = other_dates[no], {}, []
                for s in shows:
                    if s["ymd"] not in opened:
                        pending.append(s)  # CGV에 그 날짜 자체가 아직 없음
                    elif prev is not None and kobis_key(s) not in prev:  # 열린 날짜의 새 회차만 상세 확인
                        if s["ymd"] not in times:
                            times[s["ymd"]] = cgv_imax_times(no, s["ymd"])
                        if s["hhmm"] not in times[s["ymd"]]:
                            pending.append(s)
            else:
                continue  # 이번에 CGV 쪽 확인이 실패한 극장: 비교도 상태 갱신도 안 함 (다음에 다시)
        except Exception as e:
            print(f"[KOBIS 비교용 CGV 조회 오류] {SEOUL_IMAX[no]} | {e}")
            continue
        if prev is None:
            if pending:
                baseline[no] = pending
        else:
            added = [s for s in pending if kobis_key(s) not in prev]
            if added:
                new[no] = added
        st["kobis"][no] = (prev or set()) | {kobis_key(s) for s in shows}
    st["kobis_at"] = time.time()  # 실패해도 다음 조회는 KOBIS_SCAN_SEC 뒤 (KOBIS에 부담 주지 않게)
    return new, errs, baseline


def notify_kobis(st, new, errs, baseline, targets):
    """🔮 알림 전송. KOBIS_NOTIFY=admin 이면 관리자만, subs 면 극장 구독자/채널에도"""
    sent = 0
    if baseline:
        admin_notify_html(f"{ICON_SOON} KOBIS 감시 시작: 지금 CGV에 없는 IMAX 일정\n\n"
                          + build_soon_alert(baseline).split("\n", 1)[1])
    if new:
        if KOBIS_NOTIFY == "subs":
            for chat_id, u in targets.items():
                if u.get("format"):
                    continue  # 🔮 는 IMAX 일정이라 형식 채널에는 안 보냄
                mine = {no: v for no, v in new.items() if no in u.get("sites", [])}
                if not mine:
                    continue
                try:
                    send(chat_id, build_soon_alert(mine), parse_mode="HTML")
                    sent += 1
                except Exception as e:
                    print(f"{chat_id} KOBIS 알림 전송 실패: {e}")
        else:
            admin_notify_html(build_soon_alert(new))
            sent += 1
    sig = sorted(e.split(":")[0] for e in errs) or None  # 실패한 극장 목록 (같은 실패는 한 번만)
    if errs and sig != st.get("kobis_alerted"):
        admin_notify(f"{ICON_WARN} KOBIS 조회 실패 {now_kst().strftime('%H:%M')}\n"
                     + "\n".join(f"• {e}"[:300] for e in errs)
                     + "\nCGV 예매 알림은 영향 없어요.")
    elif not errs and st.get("kobis_alerted"):
        admin_notify("✅ KOBIS 조회가 다시 정상이에요")
    st["kobis_alerted"] = sig
    return sent


def load_state():
    data, _ = s3_get(STATE_KEY)
    if not data:
        return {"seen": set(), "tracked": set(), "failures": 0, "imax_dates": {}, "full_at": 0,
                "known": {}, "alerted": None, "open_dates": {}, "prio": {},
                "kobis": {}, "kobis_at": 0, "kobis_alerted": None, "fmt_tracked": set(), "transient": 0,
                "frontier": {}}
    st = {"seen": set(data.get("seen", [])), "failures": int(data.get("failures", 0)),
          "tracked": set(data.get("tracked", [])),
          "imax_dates": {k: set(v) for k, v in (data.get("imax_dates") or {}).items()},
          "full_at": float(data.get("full_at", 0)),
          "alerted": data.get("alerted"),  # 마지막으로 관리자에게 알린 오류 (정상이면 None)
          # 극장별로 지금까지 본 예매 날짜 (없는 극장은 다음 조회에서 알림 없이 채움)
          "open_dates": {k: set(v) for k, v in (data.get("open_dates") or {}).items()},
          # 극장별 우선 감시 영화의 IMAX 날짜 {극장: {movNo: [날짜]}}
          "prio": {k: {m: set(v) for m, v in by.items()} for k, by in (data.get("prio") or {}).items()},
          # 극장별로 IMAX 예매가 열린 적 있는 영화 {극장: {movNo: [이름, 마지막 상영일]}}
          # v3 에서 올라오면 비어 있음 -> 다음 조회에서 알림 없이 채움
          "known": {k: {m: list(v) for m, v in by.items()}
                    for k, by in (data.get("known") or {}).items()},
          # 극장별로 KOBIS에서 본 IMAX 회차 "날짜|시각|제목" (없는 극장은 다음 KOBIS 조회에서 기준선)
          "kobis": {k: set(v) for k, v in (data.get("kobis") or {}).items()},
          "kobis_at": float(data.get("kobis_at", 0)),
          "kobis_alerted": data.get("kobis_alerted"),
          # 기준선을 잡은 '극장:형식' (형식 채널을 새로 켜면 기존 회차는 알리지 않고 기준선만)
          "fmt_tracked": set(data.get("fmt_tracked") or []),
          "transient": int(data.get("transient", 0)),  # 일시적 오류 연속 횟수
          "frontier": dict(data.get("frontier") or {})}  # 극장별 IMAX 가 열린 마지막 날짜
    if data.get("v") == 2:  # 서울 5곳 전체를 추적하던 이전 버전
        st["tracked"] = set(SEOUL_IMAX)
    elif data.get("v") not in (3, STATE_VERSION):  # 그보다 오래된 형식은 처음부터
        st["seen"], st["tracked"] = set(), set()
    return st


def save_state(st):
    today = now_kst().strftime("%Y%m%d")
    forget = (now_kst() - timedelta(days=KNOWN_KEEP_DAYS)).strftime("%Y%m%d")
    s3_put(STATE_KEY, {
        "v": STATE_VERSION,
        "seen": sorted(k for k in st["seen"] if k[:8] >= today and key_site(k) in st["tracked"]),
        "tracked": sorted(st["tracked"]),
        "failures": st["failures"],
        "alerted": st.get("alerted"),
        "prio": {k: {m: sorted(d for d in v if d >= today) for m, v in by.items() if m in PRIORITY_MOVIES}
                 for k, by in st["prio"].items() if k in st["tracked"]},
        "open_dates": {k: sorted(d for d in v if d >= today)
                       for k, v in st["open_dates"].items() if k in st["tracked"]},
        "imax_dates": {k: sorted(d for d in v if d >= today)
                       for k, v in st["imax_dates"].items() if k in st["tracked"]},
        "known": {k: {m: v for m, v in by.items() if v[1] >= forget}
                  for k, by in st["known"].items() if k in st["tracked"]},
        "full_at": st["full_at"],
        "kobis": {k: sorted(x for x in v if x[:8] >= today)
                  for k, v in st["kobis"].items() if k in SEOUL_IMAX},  # 구독자 없는 극장도 KOBIS는 봄
        "kobis_at": st["kobis_at"],
        "kobis_alerted": st.get("kobis_alerted"),
        "transient": st.get("transient", 0),
        "frontier": {k: v for k, v in st["frontier"].items() if v and v >= today and k in st["tracked"]},
        "fmt_tracked": sorted(p for p in st["fmt_tracked"]
                              if p.split(":")[1] in EXTRA_FORMATS.get(p.split(":")[0], ())),
        "updated": now_kst().isoformat(timespec="seconds"),
    })


def build_alert(shows, firsts=(), footer="\n\n변경: /cinema (극장), /movies (영화)", fmt=None, show_links=False):
    """searchMovScnInfo 로 잡은 새 IMAX 회차 알림 (처음 열린 영화도 같은 형식).
    firsts 는 받는 사람 판단과 ➕ 버튼에만 쓰고 메시지에는 따로 표시하지 않음
    show_links: 시간마다 그 회차가 강조된 예매 화면 링크 (봇 대화방용. 채널에는 안 씀)"""
    budget = [SHOW_LINKS_MAX if show_links else 0]

    def time_label(site_no, s):
        t = fmt_time(s.get("scnsrtTm"))
        if budget[0] > 0:
            budget[0] -= 1
            return link(show_url(site_no, s), t)
        return html.escape(t)

    grouped = {}
    for site_no, s in sorted(shows, key=lambda x: (list(SEOUL_IMAX).index(x[0]), x[1]["scnYmd"],
                                                   str(x[1].get("scnsrtTm")))):
        if fmt:  # 형식 채널: 관 이름 (용산 SCREENX는 관이 2개)
            name = f"{mov_name(s)} [{str(s.get('scnsNm') or hall_label(s)).strip()}]"
        else:
            name = mov_name(s) if is_imax(s) else f"{mov_name(s)} [{hall_label(s)}]"
        grouped.setdefault(site_no, {}).setdefault(s["scnYmd"], {}).setdefault(
            (name, mov_no(s)), []).append(time_label(site_no, s))
    lines = []
    for site_no, by_day in grouped.items():
        lines.append(f"[{html.escape(SEOUL_IMAX[site_no])}]")
        for ymd, movies in by_day.items():
            for (mv, mov), times in movies.items():
                # 날짜+영화를 누르면 그 극장/날짜/영화로 예매 페이지가 바로 열림
                lines.append(f"• {link(book_url(site_no, ymd, mov), f'{fmt_date(ymd)} {mv}')}: "
                             f"{', '.join(times)}")
    names = html.escape(", ".join(SEOUL_IMAX[n] for n in grouped))
    kind = (f"{fmt} 예매 오픈!" if fmt else
            "IMAX 예매 오픈!" if all(is_imax(s) for _, s in shows) else "예매 오픈!")
    more = f"\n… 외 {len(lines) - 50}줄은 예매 페이지에서 확인" if len(lines) > 50 else ""
    if show_links and footer:
        footer = "\n\n시간을 누르면 그 회차가 표시된 예매 화면이 열려요." + footer
    return (f"{ICON_OPEN} {kind} {names} 새 회차 {len(shows)}개\n"
            + "\n".join(lines[:50]) + more + footer)


def build_date_alert(by_site, footer=True):
    """by_site: {극장: {날짜: IMAX 회차 있음}}"""
    lines = []
    for no in SEOUL_IMAX:
        if no in by_site:
            days = ", ".join(link(book_url(no, d), fmt_date(d)) + (" IMAX" if has else "")
                             for d, has in sorted(by_site[no].items()))
            lines.append(f"[{html.escape(SEOUL_IMAX[no])}] {days}")
    text = f"{ICON_DATE} 새 예매 날짜 오픈\n" + "\n".join(lines)
    if footer:
        text += ("\n(IMAX 표시가 없는 날짜는 아직 IMAX 회차가 없어요)"
                 "\n\n변경: /cinema (극장), /movies (영화)")
    return text


def acquire_lock():
    body = json.dumps({"at": time.time()}).encode()
    try:
        s3.put_object(Bucket=bucket(), Key=LOCK_KEY, Body=body, IfNoneMatch="*")
        return True
    except ParamValidationError:
        pass
    except ClientError as e:
        if e.response.get("Error", {}).get("Code") not in ("PreconditionFailed", "ConditionalRequestConflict"):
            raise
    data, _ = s3_get(LOCK_KEY)
    if data and time.time() - float(data.get("at", 0)) < LOCK_TTL_SEC:
        return False  # 이전 실행이 아직 도는 중
    s3.put_object(Bucket=bucket(), Key=LOCK_KEY, Body=body)  # 오래된 잠금은 덮어씀
    return True


def release_lock():
    try:
        # 삭제 권한 없이도 되도록 '해제됨(at=0)'으로 덮어씀
        s3.put_object(Bucket=bucket(), Key=LOCK_KEY, Body=json.dumps({"at": 0}).encode())
    except Exception as e:
        print(f"잠금 해제 실패: {e}")


def backoff_skip(failures):
    """연속 실패 중이면 2^n 분 간격으로만 조회 (최대 30분)"""
    if failures <= 0:
        return False
    every = min(2 ** failures, MAX_BACKOFF_MIN)
    minute = int(time.time() // 60)
    return minute % every != 0


def is_transient(e):
    """CGV 쪽 일시적 오류: 5xx, 타임아웃/연결 실패. (429/403/차단 페이지는 아님)"""
    status = getattr(e, "status", None)
    return isinstance(e, ApiError) and (status is None or status >= 500)


def notify_errors(st, failed, all_failed):
    """CGV 요청 실패를 관리자에게 알림. 같은 오류는 정상화될 때까지 한 번만, 정상화되면 복구 알림.
    일부 극장만 500/타임아웃이면 TRANSIENT_ALERT_RUNS 번 연속일 때만 알림 (CGV 서버가 잠깐 느린 경우)"""
    if not failed:
        st["transient"] = 0
        if st.get("alerted"):
            admin_notify("✅ CGV 조회가 다시 정상이에요")
            st["alerted"] = None
        return
    if not all_failed and all(is_transient(e) for _, e in failed):
        st["transient"] = st.get("transient", 0) + 1
        if st["transient"] < TRANSIENT_ALERT_RUNS and not st.get("alerted"):
            print(f"[일시적 오류 {st['transient']}/{TRANSIENT_ALERT_RUNS}회] 아직 알리지 않음")
            return
    else:
        st["transient"] = 0
    sig = sorted(f"{no}|{getattr(e, 'api', type(e).__name__)}|{getattr(e, 'status', '')}"
                 for no, e in failed)
    if sig == st.get("alerted"):
        return  # 이미 알린 오류
    lines = []
    for no, e in sorted(failed, key=lambda x: list(SEOUL_IMAX).index(x[0])):
        detail = e.short() if isinstance(e, ApiError) else f"{type(e).__name__}: {e}"
        lines.append(f"• {SEOUL_IMAX[no]}: {detail}"[:300])
    if all_failed:
        tail = (f"모든 극장 조회 실패 (연속 {st['failures']}회). "
                f"다음 조회는 약 {min(2 ** st['failures'], MAX_BACKOFF_MIN)}분 뒤예요.")
    else:
        tail = "나머지 조회는 정상이에요."
    if any(getattr(e, "status", None) == 429 for _, e in failed):
        tail += "\n429 = CGV가 요청이 너무 많다고 거절한 거예요."
    admin_notify(f"{ICON_WARN} CGV 조회 실패 {now_kst().strftime('%H:%M')}\n" + "\n".join(lines)
                 + f"\n{tail}\n로그: CloudWatch /aws/lambda/cgv-test 에서 \"API 오류\" 검색")
    st["alerted"] = sig


def wait_for_scan_second(now=None):
    """SCAN_SECOND 가 정해져 있으면 다음 'mm:SS' 까지 잠깐 기다림. 기다린 초를 돌려줌"""
    if SCAN_SECOND is None:
        return 0.0
    now = time.time() if now is None else now
    target = (now // 60) * 60 + SCAN_SECOND
    if target <= now + 0.05:  # 이번 분의 그 초는 이미 지남 -> 다음 분
        target += 60
    wait = target - now
    time.sleep(wait)
    return wait


def run_scan(light=False):
    if not light:
        waited = wait_for_scan_second()
        if waited:
            print(f"waited {waited:.1f}s for :{SCAN_SECOND:02d}")
    if not acquire_lock():
        return "skip: previous run still in progress"
    try:
        result = _run_scan(light)
        try:
            ob = process_outbox()
            if ob:
                result += f" | {ob}"
        except Exception as e:  # 대기열 문제로 조회 결과가 사라지면 안 됨
            print(f"[재전송 대기열 오류] {type(e).__name__}: {e}")
        return result
    finally:
        _outbox_new.clear()
        release_lock()


def light_check_wait(started, now=None):
    """매분 실행이 시작된 분의 LIGHT_CHECK_SECOND 초까지 남은 시간 (지났거나 끔이면 None)"""
    if LIGHT_CHECK_SECOND is None:
        return None
    now = time.time() if now is None else now
    target = (started // 60) * 60 + LIGHT_CHECK_SECOND
    wait = target - now
    return wait if 0 < wait <= 55 else None


def _run_scan(light=False):
    """light=True: 30초 확인. LIGHT_SITES 중 추적 중인 극장만, 새로 생긴 날짜(+우선 영화 새 날짜)만 조회"""
    subs, subs_etag = load_subs()
    if subs_etag is None and subs:  # 첫 실행: 관리자를 전체 극장 구독자로 저장
        update_subs(lambda s: None)
    targets = allowed_subs(subs)  # 알림 받을 곳: (허용된) 구독자 + 채널
    if CHANNEL_ID and CHANNEL_SITES:
        targets[CHANNEL_ID] = {"sites": CHANNEL_SITES, "channel": True}
    for c in FORMAT_CHANNELS:
        targets[c["chat"]] = {"sites": c["sites"], "channel": True, "format": c["format"]}
    needed = [n for n in SEOUL_IMAX if any(n in u.get("sites", []) for u in targets.values())]
    st = load_state()
    if backoff_skip(st["failures"]):
        return f"skip: backoff (failures {st['failures']})"
    if light:
        needed = [n for n in needed if n in LIGHT_SITES and n in st["tracked"] and n in st["open_dates"]]
        if not needed:
            return "light: no sites"
    movie_kw = os.getenv("MOVIE_KEYWORD", "").strip()
    today = now_kst().strftime("%Y%m%d")

    if not needed:
        st["tracked"] = set()
        st["failures"] = 0
        save_state(st)
        return "no subscribers"

    full = (not light) and time.time() - st["full_at"] >= FULL_SCAN_SEC
    # 빠른 조회일 때만 이미 IMAX가 있는 날짜를 건너뜀 (새로 추적하는 극장은 항상 전체 조회)
    skips = {no: (st["imax_dates"].get(no, set()) if (not full and no in st["tracked"]) else set())
             for no in needed}
    if light:  # 이미 아는 날짜는 모두 건너뜀 -> 새 날짜와 우선 영화의 새 날짜만 조회
        skips = {no: set(st["open_dates"][no]) | {"_"} for no in needed}
    # 극장들은 동시에 조회 (극장 안에서는 날짜를 순서대로, 요청 사이 간격 유지)
    # KOBIS 조회 시점이면 CGV 조회와 동시에 시작 (실행 시간이 늘어나지 않게). 비교는 CGV 결과를 반영한 뒤
    do_kobis = kobis_due(st, full) and not light
    # CGV 알림은 KOBIS를 기다리지 않음: CGV 결과를 먼저 처리/전송하고 KOBIS 결과는 맨 끝에서 받음
    others = [n for n in KOBIS_THEA if n not in needed] if do_kobis else []  # 구독자 없는 극장 (KOBIS만)

    # 날짜 하나 조회가 끝날 때마다 바로 알림 (극장 스레드에서 호출됨 -> lock)
    tracked0 = set(st["tracked"])
    prev_open = {no: (set(st["open_dates"][no]) if no in st["open_dates"] else None) for no in needed}
    early = {"keys": set(), "dates": {}}  # 즉시 전송으로 이미 알린 회차 / 새 날짜
    send_pool = ThreadPoolExecutor(max_workers=SEND_WORKERS)
    send_futures = []
    lock = threading.Lock()

    def on_day(no, ymd, day):
        if no not in tracked0:
            return  # 새로 추적하는 극장은 기준선만
        with lock:
            new_day = {k: x for k, x in day.items() if k not in st["seen"] and k not in early["keys"]
                       and (fmt_pair(no, x) is None or fmt_pair(no, x) in st["fmt_tracked"])}
            is_new_date = (prev_open.get(no) is not None and ymd not in prev_open[no]
                           and ymd not in early["dates"].get(no, set()))
            if not new_day and not is_new_date:
                return
            firsts_day = set()
            by_mov = st["known"].get(no)
            for x in new_day.values():
                if is_base(x) and by_mov is not None and mov_no(x) not in by_mov:
                    firsts_day.add((no, mov_no(x)))
            for x in new_day.values():  # 첫 오픈 판단 기록 (마지막 단계에서 다시 첫 오픈으로 보지 않게)
                if is_base(x) and by_mov is not None:
                    entry = by_mov.setdefault(mov_no(x), [mov_name(x), x["scnYmd"]])
                    entry[1] = max(entry[1], x["scnYmd"])
            early["keys"] |= set(new_day)
            dates = {}
            if is_new_date:
                early["dates"].setdefault(no, set()).add(ymd)
                dates = {no: {ymd: any(is_imax(x) for x in day.values())}}
            jobs = build_jobs(targets, new_day, dates, firsts_day)
            for job in jobs:
                send_futures.append((job, send_pool.submit(_try, deliver_job, job)))
        if jobs:
            print(f"[즉시 알림] {SEOUL_IMAX[no]} {fmt_date(ymd)}: 새 회차 {len(new_day)}"
                  f"{', 새 날짜' if is_new_date else ''} -> {len(jobs)}곳")

    pool = ThreadPoolExecutor(max_workers=len(needed) + (len(KOBIS_THEA) + len(others) if do_kobis else 0))
    frontiers = {no: st["frontier"].get(no) or max(st["imax_dates"].get(no) or [""]) or None
                 for no in needed}  # 마지막 IMAX 오픈일 (처음엔 IMAX 날짜 중 마지막)
    futures = {no: pool.submit(scan_site, no, today, movie_kw, skips[no], st["prio"].get(no),
                               prev_open[no], on_day, frontiers[no] if no in st["tracked"] else None)
               for no in needed}
    kfutures = {no: pool.submit(kobis_site, no, today) for no in KOBIS_THEA} if do_kobis else {}
    ofutures = {no: pool.submit(kobis_cgv_site, no, today) for no in others}
    pool.shutdown(wait=False)
    found, ok_sites, errors, failed = {}, set(), [], []
    prio_hits = 0
    new_dates = {}  # 극장 -> {새 예매 날짜: IMAX 회차 있음 여부}
    for no in needed:
        try:
            f, open_dates, imax_dates, prio_now, prio_new, prio_errs, real_imax = futures[no].result()
            found.update(f)
            for mov, ds in prio_new.items():
                prio_hits += len(ds)
                print(f"[우선 감시] {SEOUL_IMAX[no]} {PRIORITY_MOVIES.get(mov, mov)} "
                      f"새 IMAX 날짜 {', '.join(fmt_date(d) for d in sorted(ds))}")
            st["prio"].setdefault(no, {}).update(prio_now)
            for e in prio_errs:
                errors.append(f"{SEOUL_IMAX[no]}: {e}")
                failed.append((no, e))
                print(f"[API 오류] {SEOUL_IMAX[no]} | {e}")
            prev_dates = st["open_dates"].get(no)
            if prev_dates is not None and no in st["tracked"]:
                added = open_dates - prev_dates
                if added:
                    new_dates[no] = {d: d in real_imax for d in added}
            st["open_dates"][no] = (prev_dates or set()) | open_dates
            prev = st["imax_dates"].get(no, set())
            st["imax_dates"][no] = (imax_dates if not skips[no] else (prev & open_dates) | imax_dates)
            # 마지막 IMAX 오픈일: 전체 조회면 새로 계산, 일부만 본 조회면 더 뒤 날짜가 보일 때만 늘림
            last = max(real_imax) if real_imax else None
            if not skips[no]:
                st["frontier"][no] = last
            elif last and last > (frontiers[no] or ""):
                st["frontier"][no] = last
            ok_sites.add(no)
        except Exception as e:
            errors.append(f"{SEOUL_IMAX[no]}: {e}")
            failed.append((no, e))
            print(f"[API 오류] {SEOUL_IMAX[no]} | {e}")

    if not ok_sites and light:  # 30초 확인 실패는 다음 매분 조회에 맡김 (실패 횟수/백오프에 넣지 않음)
        send_pool.shutdown(wait=True)
        return f"light fail: {'; '.join(errors)}"
    if not ok_sites:
        send_pool.shutdown(wait=True)
        st["failures"] += 1
        notify_errors(st, failed, all_failed=True)
        st["tracked"] &= set(needed)
        save_state(st)
        return f"fail {st['failures']}: {'; '.join(errors)}"

    st["failures"] = 0
    notify_errors(st, failed, all_failed=False)

    # 이전부터 추적하던 극장의 새 회차만 알림. 새로 구독자가 생긴 극장은 조용히 기준선만 저장
    new = {k: s for k, s in found.items() if k not in st["seen"] and key_site(k) in st["tracked"]
           and (fmt_pair(key_site(k), s) is None or fmt_pair(key_site(k), s) in st["fmt_tracked"])}
    newly_tracked = ok_sites - st["tracked"]

    # 극장별로 처음 IMAX 예매가 열린 영화. 영화 목록을 처음 만드는 극장(신규 추적, 업그레이드 직후)은 제외
    base_found = {k: s for k, s in found.items() if is_base(s)}  # 4DX/SCREENX 는 첫 오픈 판단에서 제외
    firsts = set()
    for k, s in base_found.items():
        site_no, no = key_site(k), mov_no(s)
        by_mov = st["known"].get(site_no)
        if by_mov is not None and no not in by_mov and site_no in st["tracked"]:
            firsts.add((site_no, no))
    for no_site in ok_sites:
        st["known"].setdefault(no_site, {})
    for k, s in base_found.items():
        entry = st["known"][key_site(k)].setdefault(mov_no(s), [mov_name(s), s["scnYmd"]])
        entry[0] = mov_name(s)
        entry[1] = max(entry[1], s["scnYmd"])

    # 날짜별로 이미 보낸 것 빼고 남은 것 (보통은 즉시 전송에서 다 나가고 여기는 비어 있음)
    new_total, dates_total = len(new), sum(len(v) for v in new_dates.values())
    new = {k: v for k, v in new.items() if k not in early["keys"]}
    new_dates = {no: {d: v for d, v in ds.items() if d not in early["dates"].get(no, set())}
                 for no, ds in new_dates.items()}
    new_dates = {no: ds for no, ds in new_dates.items() if ds}
    if new or new_dates:
        for job in build_jobs(targets, new, new_dates, firsts):
            send_futures.append((job, send_pool.submit(_try, deliver_job, job)))
    sent, blocked = 0, []
    for job, fu in send_futures:  # 즉시 전송 + 마지막 전송 결과 모으기
        chat_id, is_channel = job[0], job[1]
        err = fu.result()
        if err is None:
            sent += 1
            continue
        print(f"{chat_id} 전송 실패: {err}")
        if retryable(err):
            queue_retry(job, err)  # 429/5xx/연결 실패 -> 재전송 대기열
        elif isinstance(err, TelegramError) and err.code == 403 and not is_channel:
            blocked.append(chat_id)  # 봇을 차단하거나 대화를 삭제한 사용자
        elif is_channel:
            admin_notify(f"{ICON_WARN} 채널 {chat_id} 전송 실패: {err}\n봇이 채널 관리자인지 확인해 주세요.")
    send_pool.shutdown(wait=False)
    if blocked:
        update_subs(lambda s: [s.pop(c, None) for c in blocked])

    st["seen"] |= set(found)
    if full:  # 전체 날짜를 본 극장은 형식 채널 기준선 완료 -> 다음부터 새 회차 알림
        for no in ok_sites - {no for no, _ in failed}:
            st["fmt_tracked"] |= {f"{no}:{f}" for f in EXTRA_FORMATS.get(no, ())}
    # 우선 감시(ByMov) 실패는 날짜 조회와 별개라 전체 조회 완료로 봄 (실패할 때마다 매분 전체 조회가 되지 않게)
    if full and ok_sites >= set(needed):
        st["full_at"] = time.time()
    # 이번에 실패한 극장은 추적 상태를 유지 (다음 성공 때 놓친 회차를 알림). 30초 확인은 추적 목록을 안 바꿈
    if not light:
        st["tracked"] = ok_sites | (st["tracked"] & set(needed))

    # KOBIS: CGV 예매 전에 등록된 IMAX 일정 (CGV 조회 결과를 반영한 뒤 비교)
    soon = None
    try:
        if do_kobis:
            kresults, kother = {}, {}
            for dst, futs in ((kresults, kfutures), (kother, ofutures)):
                for no, fu in futs.items():
                    try:
                        dst[no] = fu.result()
                    except Exception as e:
                        dst[no] = e
            ksites = {n for n in ok_sites if n not in {no for no, _ in failed}}
            cgv_imax = {(x["scnYmd"], key_site(k), str(x.get("scnsrtTm"))) for k, x in found.items() if is_imax(x)}
            soon, kerrs, kbase = scan_kobis(st, kresults, ksites, kother, cgv_imax)
            sent += notify_kobis(st, soon, kerrs, kbase, targets)
    except Exception as e:  # KOBIS 쪽 문제로 CGV 알림 상태 저장이 막히면 안 됨
        print(f"[KOBIS 오류] {e}")
    save_state(st)

    result = (f"{'light' if light else 'full' if full else 'quick'}: subs {len(subs)}, sites {len(needed)}, "
              f"imax {len(found)}, new {new_total}, "
              f"dates {dates_total}, prio {prio_hits}, "
              f"first {sorted(no for _, no in firsts)}, "
              f"sent {sent}, baselined {sorted(newly_tracked)}")
    if soon is not None:
        result += f", kobis {sum(len(v) for v in soon.values())}"
    if errors:
        result += f", partial errors {len(errors)}"
    return result


# ───────────────────────── 진입점 ─────────────────────────
def lambda_handler(event, context):
    event = event or {}
    if "http" in (event.get("requestContext") or {}):  # Function URL (텔레그램 웹훅)
        return handle_webhook(event)
    if event.get("test_notify"):
        admin_notify(f"{ICON_TEST} CGV 알리미 테스트\n알림이 정상적으로 도착했어요.")
        return {"result": "test notify sent"}
    if event.get("test_alert"):  # 링크 확인용 예시 알림 (관리자에게만). 실제 열려 있는 IMAX 회차로 만듦
        site = str(event.get("site") or "0013")
        today = now_kst().strftime("%Y%m%d")
        ymd = str(event.get("ymd") or "")
        if not ymd:
            ymds = sorted(d for d in load_state()["imax_dates"].get(site, set()) if d > today)
            ymd = ymds[0] if ymds else today
        shows = [s for s in get_json("searchMovScnInfo", siteNo=site, scnYmd=ymd, rtctlScopCd="08")
                 if is_imax(s)][:4]
        if not shows:
            return {"result": f"{SEOUL_IMAX.get(site, site)} {ymd} IMAX 회차 없음"}
        text = build_alert([(site, s) for s in shows], show_links=True)
        send(os.environ["TELEGRAM_CHAT_ID"], f"{ICON_TEST} 예시 알림 (실제 회차, 링크 확인용)\n\n" + text,
             parse_mode="HTML")
        return {"result": f"test alert sent: {ymd} " + ", ".join(fmt_time(s.get('scnsrtTm')) for s in shows)}
    if event.get("test_channel"):  # 채널 전송 확인용 (IMAX 채널 + 형식 채널)
        # true = 전체, "@a,@b" = 그 채널들만
        only = event["test_channel"]
        only = {x.strip() for x in only.split(",") if x.strip()} if isinstance(only, str) else None
        done = []
        if CHANNEL_ID and (only is None or CHANNEL_ID in only):
            send(CHANNEL_ID, f"{ICON_TEST} CGV IMAX 알리미 연결 확인\n새 IMAX 회차가 열리면 이 채널로 알려드릴게요.")
            done.append(CHANNEL_ID)
        for c in FORMAT_CHANNELS:
            if only is not None and c["chat"] not in only:
                continue
            names = ", ".join(SEOUL_IMAX[n] for n in c["sites"])
            send(c["chat"], f"{ICON_TEST} CGV {names} {c['format']} 알리미 연결 확인\n"
                            f"새 {c['format']} 회차가 열리면 이 채널로 알려드릴게요.")
            done.append(c["chat"])
        return {"result": f"test sent to {', '.join(done)}" if done else "CHANNEL_ID/FORMAT_CHANNELS 없음"}
    if event.get("setup_webhook"):
        return setup_webhook(event["setup_webhook"])
    if event.get("prune_subs"):  # 비공개 모드에서 허용되지 않은 구독자 지우기
        removed = prune_subs()
        if removed:
            admin_notify("비공개 봇: 구독자에서 뺐어요\n" + "\n".join(removed))
        return {"removed": removed}
    if event.get("setup_commands"):  # 명령어 메뉴만 다시 등록 (웹훅은 그대로)
        return setup_commands()
    started = time.time()
    result = run_scan()
    print(result)
    wait = light_check_wait(started) if not result.startswith("skip") else None
    if wait is not None:  # 같은 분의 LIGHT_CHECK_SECOND 초에 한 번 더 (새 날짜만 가볍게)
        time.sleep(wait)
        light = run_scan(light=True)
        print(light)
        result += f" | {light}"
    return {"result": result}
