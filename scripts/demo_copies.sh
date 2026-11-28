#!/usr/bin/env bash
# 试验副本端到端演示：需要服务已在 http://127.0.0.1:8000 运行
#
# 流程：
#   1. 原环境提交一个中断轮（第一笔发 50 字节断流）
#   2. 从该中断现场开试验副本（带两项创建预算，返回两项实际峰值）
#   3. 演示超预算回滚（原环境照旧、不留副本）
#   4. 清空原环境，再用副本重试成功（两边互不影响）
#   5. 重启后用同一副本号查询，已成功的重试仍生效
set -euo pipefail

BASE="${BASE:-http://127.0.0.1:8000}"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

req() { # req <name> -> 从 /samples 取出某组请求体存为文件
  local out="$TMP/$1.json"
  curl -sS "$BASE/api/v1/samples" | python3 -c "
import json,sys
data=json.load(sys.stdin)
open('$out','w',encoding='utf-8').write(json.dumps(data['requests']['$1'], ensure_ascii=False))
"
  echo "$out"
}

echo "== 0. 健康检查 =="
curl -sS "$BASE/health"; echo

echo
echo "== 1. 原环境：提交中断轮（第一笔发 50 字节后断流） =="
F="$(req 4_interrupt)"
curl -sS -X POST "$BASE/api/v1/rounds" -H 'Content-Type: application/json' --data-binary "@$F" \
  | python3 -c "import json,sys;d=json.load(sys.stdin);print('status =',d['status'],'; registry sent =',d['sources']['registry']['sent'],'; attempts =',len(d['attempts']))"

echo
echo "== 2. 超预算创建（条目上限 3）-> 应 400 回滚，不留副本 =="
curl -sS -w '\nHTTP %{http_code}\n' -X POST "$BASE/api/v1/copies" \
  -H 'Content-Type: application/json' \
  -d '{"max_new_entries": 3, "max_new_body_bytes": 100000}'

echo
echo "== 3. 正常创建试验副本（返回两项实际峰值，临时文件与元数据已计入） =="
CREATE="$(curl -sS -X POST "$BASE/api/v1/copies" \
  -H 'Content-Type: application/json' \
  -d '{"max_new_entries": 100, "max_new_body_bytes": 100000}')"
echo "$CREATE" | python3 -m json.tool
CID="$(echo "$CREATE" | python3 -c "import json,sys;print(json.load(sys.stdin)['copy_id'])")"

echo
echo "== 4. 副本固定中断现场：sent=50、1 次尝试 =="
curl -sS "$BASE/api/v1/status?copy_id=$CID" \
  | python3 -c "import json,sys;d=json.load(sys.stdin);print('copy',d['copy_id'],'status =',d['status'],'; sent =',d['sources']['registry']['sent'],'; attempts =',len(d['attempts']))"

echo
echo "== 5. 清空原环境（节点与轮次记录），副本不受影响 =="
curl -sS -X POST "$BASE/api/v1/admin/reset"; echo
curl -sS "$BASE/api/v1/status" \
  | python3 -c "import json,sys;d=json.load(sys.stdin);print('原环境 active =',d['active'])"
curl -sS "$BASE/api/v1/status?copy_id=$CID" \
  | python3 -c "import json,sys;d=json.load(sys.stdin);print('副本 status =',d['status'],'; sent =',d['sources']['registry']['sent'])"

echo
echo "== 6. 用副本重试：按剩余额度重新规划并成功（50 + 1396 = 1446） =="
curl -sS -X POST "$BASE/api/v1/rounds/retry?copy_id=$CID" \
  -H 'Content-Type: application/json' -d '{}' \
  | python3 -c "import json,sys;d=json.load(sys.stdin);print('copy status =',d['status'],'; sent =',d['sources']['registry']['sent'],'; attempts =',len(d['attempts']))"

echo
echo "== 7. 副本清单（含创建预算与实际峰值） =="
curl -sS "$BASE/api/v1/copies" | python3 -m json.tool

echo
echo "提示：重启服务后仍可用副本号 $CID 调 /api/v1/status?copy_id=$CID 与 /retry?copy_id=$CID"
