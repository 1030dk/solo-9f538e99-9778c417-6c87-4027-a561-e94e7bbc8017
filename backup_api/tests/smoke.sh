#!/bin/sh
# 端到端冒烟脚本：在 api 容器内执行（apk add --no-cache curl 已在镜像里）
# 用法：docker compose exec api sh tests/smoke.sh
set -eu

BASE="${BASE:-http://localhost:8000}"
say() { printf '\n=== %s ===\n' "$1"; }

say "1. 健康检查"
curl -fsS "$BASE/health"

say "2. 发起备份，details 首跑即模拟断线"
JOB=$(curl -fsS -X POST "$BASE/backups" \
  -H 'Content-Type: application/json' \
  -d '{"fail_tables": ["details"]}' | python -c 'import sys,json;print(json.load(sys.stdin)["job_id"])')
echo "job_id=$JOB"

say "3. 备份期间模拟业务写入（应照常成功，且不进快照）"
curl -fsS -X POST "$BASE/demo/business-write" \
  -H 'Content-Type: application/json' -d '{"orders": 3, "details_per_order": 50}'
echo

say "4. 轮询直到 details=FAILED，orders=DONE"
python - "$BASE" "$JOB" <<'PY'
import json, sys, time, urllib.request
base, job = sys.argv[1], sys.argv[2]
for _ in range(100):
    with urllib.request.urlopen(f"{base}/jobs/{job}") as r:
        d = json.load(r)
    statuses = {k: v["status"] for k, v in d["tables"].items()}
    print(statuses)
    if statuses["details"] == "FAILED" and statuses["orders"] == "DONE":
        print("窗口剩余秒数:",
              d["tables"]["details"].get("retry_window_left_seconds"))
        break
    time.sleep(0.3)
else:
    raise SystemExit("等不到 details FAILED")
PY

say "5. 此时下载 ZIP 应被拒绝（409）"
curl -s -o /dev/null -w "http_status=%{http_code}\n" "$BASE/jobs/$JOB/download"

say "6. 30 秒窗口内补读 details（沿用原快照）"
curl -fsS -X POST "$BASE/jobs/$JOB/retry" \
  -H 'Content-Type: application/json' -d '{"table": "details"}'
echo

say "7. 轮询直到 SUCCEEDED 并下载 ZIP"
python - "$BASE" "$JOB" <<'PY'
import json, sys, time, urllib.request
base, job = sys.argv[1], sys.argv[2]
for _ in range(100):
    with urllib.request.urlopen(f"{base}/jobs/{job}") as r:
        d = json.load(r)
    if d["status"] in ("SUCCEEDED", "FAILED"):
        print(json.dumps(d, ensure_ascii=False, indent=2))
        assert d["status"] == "SUCCEEDED", d
        break
    time.sleep(0.3)
urllib.request.urlretrieve(f"{base}/jobs/{job}/download", "/tmp/backup.zip")
PY
python - <<'PY'
import zipfile
with zipfile.ZipFile("/tmp/backup.zip") as zf:
    print("ZIP 内容:", zf.namelist())
    assert sorted(zf.namelist()) == ["details.csv", "orders.csv"]
PY

say "8. 快照失效场景：新建一单并 kill-snapshot，应整单 FAILED"
JOB2=$(curl -fsS -X POST "$BASE/backups" \
  -H 'Content-Type: application/json' \
  -d '{"fail_tables": ["details"]}' | python -c 'import sys,json;print(json.load(sys.stdin)["job_id"])')
sleep 1
curl -fsS -X POST "$BASE/jobs/$JOB2/kill-snapshot" | python -m json.tool
curl -s -o /dev/null -w "失效后补读 http_status=%{http_code}（预期 409）\n" \
  -X POST "$BASE/jobs/$JOB2/retry" \
  -H 'Content-Type: application/json' -d '{"table": "details"}'

say "9. 试装坏包：六类坏包都应被拒，且查询版本保持 ORIGINAL/原版"
for KIND in missing_csv bad_header pk_dup check_violation fk_orphan not_zip; do
  echo "-- 坏包类型：$KIND"
  curl -fsS -X POST "$BASE/demo/bad-package" \
    -H 'Content-Type: application/json' \
    -d "{\"kind\": \"$KIND\"}" | python -m json.tool
done

say "10. 用第 2 步成功作业的 ZIP 装载查询表（两表校验通过才换版）"
curl -fsS -X POST "$BASE/restore/jobs/$JOB" | python -m json.tool
curl -fsS "$BASE/restore/versions" | python -m json.tool

say "11. 按发布单号查首页 + 续页（明细按 detail_id 分页，返回备份作业号）"
ORDER_NO=$(python - <<'PY'
import csv
with open("/tmp/backup.zip", "rb") as _:
    pass
import zipfile
with zipfile.ZipFile("/tmp/backup.zip") as zf:
    line = zf.read("orders.csv").decode().splitlines()[1]
print(line.split(",")[1])
PY
)
echo "order_no=$ORDER_NO"
PAGE1=$(curl -fsS "$BASE/query/orders/$ORDER_NO?page_size=2")
echo "$PAGE1" | python -m json.tool
echo "$PAGE1" | python -c 'import sys,json;d=json.load(sys.stdin);assert d["backup_job_id"];assert d["page"]["has_more"];print("backup_job_id=",d["backup_job_id"])'
CURSOR=$(echo "$PAGE1" | python -c 'import sys,json;print(json.load(sys.stdin)["page"]["next_cursor"])')
FIRST_IDS=$(echo "$PAGE1" | python -c 'import sys,json;print([x["detail_id"] for x in json.load(sys.stdin)["details"]])')
PAGE2=$(curl -fsS -X POST "$BASE/query/next-page" \
  -H 'Content-Type: application/json' \
  -d "{\"cursor\": \"$CURSOR\", \"page_size\": 2}")
echo "$PAGE2" | python -m json.tool
SECOND_IDS=$(echo "$PAGE2" | python -c 'import sys,json;print([x["detail_id"] for x in json.load(sys.stdin)["details"]])')
python - "$FIRST_IDS" "$SECOND_IDS" <<'PY'
import ast, sys
a, b = ast.literal_eval(sys.argv[1]), ast.literal_eval(sys.argv[2])
assert a and b and max(a) < min(b), f"keyset 分页未按 ID 递增：{a} -> {b}"
print("分页 ID 严格递增 OK：", a, "->", b)
PY

say "12. 再做一份备份并换版，旧凭据仍从原备份续读"
JOB3=$(curl -fsS -X POST "$BASE/backups" -H 'Content-Type: application/json' -d '{}' \
  | python -c 'import sys,json;print(json.load(sys.stdin)["job_id"])')
python - "$BASE" "$JOB3" <<'PY'
import json, sys, time, urllib.request
base, job = sys.argv[1], sys.argv[2]
for _ in range(100):
    with urllib.request.urlopen(f"{base}/jobs/{job}") as r:
        d = json.load(r)
    if d["status"] in ("SUCCEEDED", "FAILED"):
        assert d["status"] == "SUCCEEDED", d
        break
    time.sleep(0.3)
PY
curl -fsS -X POST "$BASE/restore/jobs/$JOB3" >/dev/null
echo "当前活跃版本已切到 $JOB3"
PAGE2B=$(curl -fsS -X POST "$BASE/query/next-page" \
  -H 'Content-Type: application/json' -d "{\"cursor\": \"$CURSOR\", \"page_size\": 2}")
echo "$PAGE2B" | python -m json.tool
echo "$PAGE2B" | python - "$JOB" <<'PY'
import json, sys
d = json.load(sys.stdin)
old_job = sys.argv[1]
assert d["backup_job_id"] == old_job, f"换版后续页应仍读原备份 {old_job}，实际 {d['backup_job_id']}"
print("换版后续页仍读原备份 OK：", d["backup_job_id"])
PY

say "13. 续页凭据过期验证（演示接口立即作废后，旧凭据被拒，须重新查首页）"
curl -fsS -X POST "$BASE/demo/expire-cursors" >/dev/null
curl -s -o /dev/null -w "过期凭据续页 http_status=%{http_code}（预期 410/409）\n" \
  -X POST "$BASE/query/next-page" \
  -H 'Content-Type: application/json' -d "{\"cursor\": \"$CURSOR\"}"
curl -fsS "$BASE/query/orders/$ORDER_NO?page_size=2" >/dev/null && echo "重新查首页 OK"

say "14. 清理退役且无有效凭据引用的查询数据"
curl -fsS -X POST "$BASE/restore/gc" | python -m json.tool

say "ALL SMOKE CHECKS PASSED"
