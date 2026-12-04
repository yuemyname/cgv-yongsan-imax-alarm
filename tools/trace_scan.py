"""Lambda 조회 순서 기록 (읽기 전용)

CloudShell(서울 리전)에서 실행: python3 tools/trace_scan.py [quick|full|light ...]
- Lambda 환경 변수와 S3 상태를 그대로 읽어 실제 조회 순서대로 CGV/KOBIS 를 호출하고, 호출마다 한 줄씩 출력
- 텔레그램 전송, S3 쓰기는 모두 막음 (알림도 안 가고 상태도 안 바뀜)
"""
import os
import sys
import json
import time
import threading

import boto3

FN = os.getenv("FUNCTION_NAME", "cgv-test")
cfg = boto3.client("lambda", region_name="ap-northeast-2").get_function_configuration(FunctionName=FN)
env = dict(cfg.get("Environment", {}).get("Variables", {}))
env["TELEGRAM_BOT_TOKEN"] = "0:trace"  # 실제 토큰은 쓰지 않음
os.environ.update(env)
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "lambda"))
import lambda_function as m  # noqa: E402

m.tg = lambda method, **p: {"ok": True, "result": {}}
m.s3_put = lambda *a, **k: None
m.s3.delete_object = lambda **k: None

rows, t0 = [], [0.0]
rlock = threading.Lock()


def fmt_d(ymd):
    return f"{ymd[4:6]}/{ymd[6:8]}" if ymd else ""


def summarize(path, params, res):
    site = params.get("siteNo", "")
    if path == "searchSiteScnscYmdListBySite":
        ds = [d["scnYmd"] for d in res if d.get("scnYmd", "") >= m.now_kst().strftime("%Y%m%d")]
        return "", f"날짜 {len(ds)}개 ({fmt_d(ds[0])}~{fmt_d(ds[-1])})" if ds else "날짜 없음"
    if path == "searchSiteScnscYmdListByMov":
        mov = m.PRIORITY_MOVIES.get(params.get("movNo"), params.get("movNo"))
        ds = sorted(r["scnYmd"] for r in res)
        kind = "IMAX" if params.get("attrCd") == "04" else "전체 형식"
        return mov, f"{kind} 날짜 {len(ds)}개" + (f" (마지막 {fmt_d(ds[-1])})" if ds else "")
    if path == "searchMovScnInfo":
        by = {}
        for s in res:
            if m.is_target(s, "", site):
                f = m.show_format(s) or ("IMAX" if m.is_imax(s) else "일반")
                by.setdefault(f, {}).setdefault(m.mov_name(s), 0)
                by[f][m.mov_name(s)] += 1
        movies = sorted({mv for d in by.values() for mv in d})
        out = " / ".join(f"{f} {sum(d.values())}회" for f, d in by.items()) or "대상 회차 없음"
        return ", ".join(movies), f"전체 {len(res)}회 · {out}"
    return "", f"{len(res)}건"


orig_get_json = m.get_json


def traced_get_json(path, _timeout=15, **params):
    start = time.time()
    try:
        res = orig_get_json(path, _timeout=_timeout, **params)
        err = None
    except Exception as e:
        res, err = None, e
    took = time.time() - start
    if err is None:
        mov, result = summarize(path, params, res)
    else:
        mov, result = m.PRIORITY_MOVIES.get(params.get("movNo"), ""), f"오류: {type(err).__name__} {err}"[:80]
    with rlock:
        rows.append((start - t0[0], took, m.SEOUL_IMAX.get(params.get("siteNo"), params.get("siteNo")),
                     path, fmt_d(params.get("scnYmd", "")), mov, result))
    if err is not None:
        raise err
    return res


m.get_json = traced_get_json

orig_kobis = m.fetch_kobis


def traced_kobis(site_no, start, end):
    t = time.time()
    try:
        res = orig_kobis(site_no, start, end)
        result = f"상영 {len(res)}회 (IMAX {sum(1 for x in res if 'IMAX' in (x.get('fmt') or '').upper())})"
        return res
    except Exception as e:
        result = f"오류: {e}"[:80]
        raise
    finally:
        with rlock:
            rows.append((t - t0[0], time.time() - t, m.SEOUL_IMAX.get(site_no, site_no), "KOBIS findShowHistorySc",
                         f"{fmt_d(start.replace('-', ''))}~{fmt_d(end.replace('-', ''))}", "", result))


m.fetch_kobis = traced_kobis

orig_load_state = m.load_state


def run(mode):
    def load_state():
        st = orig_load_state()
        st["full_at"] = 0 if mode == "full" else time.time()
        return st

    m.load_state = load_state
    rows.clear()
    t0[0] = time.time()
    result = m._run_scan(light=(mode == "light"))
    total = time.time() - t0[0]
    print(f"\n===== {mode} | {m.now_kst():%H:%M:%S} | {total:.1f}s | {result}")
    print("순서\t시작(s)\t걸림(s)\t극장\tAPI\t조회일자\t영화\t결과")
    for i, (at, took, site, api, ymd, mov, res) in enumerate(sorted(rows), 1):
        print(f"{i}\t{at:.2f}\t{took:.2f}\t{site}\t{api}\t{ymd}\t{mov}\t{res}")


for mode in (sys.argv[1:] or ["quick", "full", "light"]):
    run(mode)
