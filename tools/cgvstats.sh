# CGV 알리미 로그 분석: cgvstats [기간]   예) cgvstats 1h / cgvstats 1d / cgvstats 7d
cgvstats(){
  local since="${1:-1d}"
  echo "CGV 알리미 로그 분석 (최근 $since)"
  aws logs tail /aws/lambda/cgv-test --since "$since" --format short --region ap-northeast-2 2>&1 | awk '
  /^An error occurred|^aws: error/ { print "  오류: " $0; err=1; next }
  {
    ts=$1; msg=substr($0, length($1) + 2)
    h=substr(ts, 12, 2) + 9; if (h >= 24) h -= 24
    if (first == "") first=ts; last=ts
  }
  msg ~ /^(full|quick):/ {
    ok++; if (msg ~ /^full/) full++; else quick++; hok[h]++
    if (match(msg, /new [0-9]+/))   nnew  += substr(msg, RSTART+4, RLENGTH-4)
    if (match(msg, /dates [0-9]+/)) ndate += substr(msg, RSTART+6, RLENGTH-6)
    if (match(msg, /sent [0-9]+/))  nsent += substr(msg, RSTART+5, RLENGTH-5)
    if (msg ~ /first \[[^]]/) nfirst++
    if (msg ~ /partial errors/) partial++
  }
  msg ~ /^fail [0-9]+:/            { fail++; hfail[h]++ }
  msg ~ /^skip: backoff/           { backoff++ }
  msg ~ /^skip: previous/          { overlap++ }
  msg ~ /^no subscribers/          { nosub++ }
  msg ~ /^-> /                     { tg++ }
  msg ~ /^\[API 오류\]/ {
    s=msg; sub(/^\[API 오류\] /, "", s)
    th=s; sub(/ \|.*/, "", th)
    api=s; sub(/^[^|]*\| /, "", api); sub(/\(.*/, "", api)
    code=s; sub(/.*-> /, "", code); split(code, c, " "); code=c[1] " " c[2]
    key=th " / " api " / " code; e[key]++; nerr++
  }
  msg ~ /조회 실패: / {   # 2026-11-28 이전 형식
    th=msg; sub(/^\[/, "", th); sub(/\].*/, "", th)
    code=msg; sub(/.*조회 실패: /, "", code); key=th " / (API 미기록) / " substr(code, 1, 40); e[key]++; nerr++
  }
  msg ~ /^REPORT/ && match(msg, /Duration: [0-9.]+ ms/) {
    d=substr(msg, RSTART+10, RLENGTH-13) + 0; dsum += d; dn++; if (d > dmax) dmax = d
  }
  END {
    if (err) exit
    if (first == "") { print "  로그가 없어요."; exit }
    printf "  기간: %s ~ %s (UTC)\n\n", substr(first,1,16), substr(last,1,16)
    printf "[실행]\n  성공 %d회 (전체 조회 %d, 빠른 조회 %d)\n", ok, full, quick
    printf "  전체 실패 %d회 · 일부 극장 실패 %d회 · 실패로 쉬어감 %d회 · 겹쳐서 건너뜀 %d회\n", fail, partial, backoff, overlap
    if (dn) printf "  평균 실행 시간 %.1f초 (최대 %.1f초, 봇 명령 포함 %d회 기준)\n", dsum/dn/1000, dmax/1000, dn
    printf "\n[알림]\n  새 IMAX 회차 %d개 · 새 예매 날짜 %d개 · 첫 오픈 영화가 잡힌 실행 %d회\n", nnew, ndate, nfirst
    printf "  알림 받은 사람 합계 %d명 · 텔레그램 발송 줄 %d개\n", nsent, tg
    printf "\n[CGV 요청 오류] %d건\n", nerr
    for (k in e) printf "  %4d  %s\n", e[k], k
    printf "\n[시간대별 (한국 시간)]  시:성공/실패\n  "
    for (i = 0; i < 24; i++) if (hok[i] || hfail[i]) { printf "%02d시:%d/%d  ", i, hok[i], hfail[i]; if (++col % 6 == 0) printf "\n  " }
    print ""
  }'
}
