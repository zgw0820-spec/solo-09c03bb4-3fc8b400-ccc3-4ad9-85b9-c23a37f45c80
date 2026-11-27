#!/usr/bin/env bash
# 复现 3：旧月表被 ACCESS EXCLUSIVE 锁住时，点“立即刷新”先看到摘除进度，不等行数；
#         该月行数显示「—」，其他月份仍有实际行数；锁释放后的刷新自动补回行数。
# 用法: BASE_URL=http://localhost:8000 ./scripts/demo_locked_rows.sh
set -euo pipefail
BASE="${BASE_URL:-http://localhost:8000}"

say()  { printf '\n\033[1;36m== %s ==\033[0m\n' "$*"; }
jget() { python3 -c "import sys,json;d=json.load(sys.stdin);print($1)"; }
state() { curl -s "$BASE/api/state"; }
old_month() {
  state | python3 -c "
import sys,json
d=json.load(sys.stdin)
ms=sorted(p['month'] for p in d['partitions'])
print(ms[0] if ms else '')"
}

say "0. 复位：确保旧月挂接、行数已算出"
curl -s -X POST "$BASE/api/reset" | jget "d"
OLD=$(old_month); echo "旧月 = $OLD"
sleep 1; state >/dev/null; sleep 1
state | jget "[(p['month'],p['rows']) for p in d['partitions']]"

say "1. 锁住旧月物理表（模拟在线维护 ACCESS EXCLUSIVE），持续 12 秒"
curl -s -X POST "$BASE/api/simulate/table-lock" -H 'Content-Type: application/json' \
  -d "{\"month\":\"$OLD\",\"seconds\":12}" | jget "d"
sleep 1

say "2. 锁住期间连续刷新：接口应立即返回，旧月「—」并标注锁定，其他月份行数正常"
for i in 1 2 3; do
  t0=$(date +%s%N)
  S=$(state)
  t1=$(date +%s%N)
  echo "  第${i}次刷新耗时 $(( (t1-t0)/1000000 ))ms"
  echo "$S" | python3 -c "
import sys,json
d=json.load(sys.stdin)
for p in d['partitions']:
    rows = '—' if p['rows'] is None else p['rows']
    print('    %s  %s  rows=%s  blocked=%s' % (p['month'], p['state'], rows, p['blocked']))
for a in d['archives']:
    print('    [归档] %s  rows=%s' % (a['month'], a['rows']))
"
  sleep 2
done

say "3. 释放演示锁"
curl -s -X POST "$BASE/api/simulate/table-lock/cancel" | jget "d"
sleep 2

say "4. 锁释放后刷新：旧月行数自动补回"
for i in 1 2 3; do
  state | python3 -c "
import sys,json
d=json.load(sys.stdin)
m='$OLD'
p=next((x for x in d['partitions'] if x['month']==m), None)
if p is None:
    a=next((x for x in d['archives'] if x['month']==m), None)
    print('    %s  归档 rows=%s' % (m, a and a['rows']))
else:
    print('    %s  %s  rows=%s  blocked=%s' % (m, p['state'], p['rows'], p['blocked']))
"
  sleep 1
done

say "5. 月表被删并按原名补建：旧表行数不会回填到新表"
echo "  先确认旧表当前行数："
state | python3 -c "
import sys,json
d=json.load(sys.stdin)
m='$OLD'
p=next((x for x in d['partitions'] if x['month']==m), None)
a=next((x for x in d['archives'] if x['month']==m), None)
print('    rows =', (p or a or {}).get('rows'))"
echo "  摘除旧月（使其成为独立归档表）"
curl -s -X POST "$BASE/api/detach/$OLD" | jget "d"
for _ in $(seq 1 40); do
  if state | python3 -c "
import sys,json
d=json.load(sys.stdin);sys.exit(0 if any(a['month']=='$OLD' for a in d['archives']) else 1)"; then break; fi
  sleep 1
done
echo "  删除该月表并按原名补建空表"
curl -s -X POST "$BASE/api/simulate/recreate/$OLD" | jget "d"
sleep 1
echo "  连续刷新（旧缓存 3000 绝不能出现在新表上）："
for i in 1 2 3; do
  state | python3 -c "
import sys,json
d=json.load(sys.stdin)
m='$OLD'
a=next((x for x in d['archives'] if x['month']==m), None)
print('    第$i次: rows=%s' % (a and a['rows']))"
  sleep 1
done
echo "  预期：先「—」再 0，绝不显示旧的 3000"

say "完成：锁住时刷新不等行数、旧月「—」、其他月正常；解锁后自动补回；同名重建不回填旧行数"
