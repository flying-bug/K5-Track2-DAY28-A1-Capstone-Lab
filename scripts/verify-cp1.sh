#!/usr/bin/env bash
# Tự kiểm CP1 theo guides/PHASES.md. In PASS/FAIL từng mục, không in secret. Thoát 1 nếu có mục rớt.
set -uo pipefail
cd "$(dirname "$0")/.."
set -a; . ./.env; set +a
LL=http://127.0.0.1:28108
QD=http://127.0.0.1:28107
fails=0
ok()   { echo "[PASS] $*"; }
bad()  { echo "[FAIL] $*"; fails=$((fails+1)); }
check() { local d=$1; shift; if "$@"; then ok "$d"; else bad "$d"; fi; }
psqlc() { docker compose exec -T postgres psql -U postgres -d capstone -Atc "$1"; }

echo "== CP1 · Core  ($(date -u +%Y-%m-%dT%H:%M:%SZ))"

echo "-- Postgres"
docker compose exec -T postgres pg_isready -U postgres -d capstone
check "pg_isready" docker compose exec -T postgres pg_isready -q -U postgres -d capstone
check "wal_level = logical" test "$(psqlc 'SHOW wal_level')" = logical
check "extension vector có trong \\dx" test -n "$(psqlc "SELECT extversion FROM pg_extension WHERE extname='vector'")"
echo "   databases: $(psqlc "SELECT string_agg(datname, ',' ORDER BY datname) FROM pg_database WHERE NOT datistemplate")"
echo "   roles:     $(psqlc "SELECT string_agg(rolname || CASE WHEN rolreplication THEN '(repl)' ELSE '' END, ',' ORDER BY rolname) FROM pg_roles WHERE rolcanlogin AND rolname <> 'postgres'")"
echo "   tables:    $(psqlc "SELECT string_agg(table_schema||'.'||table_name, ',' ORDER BY 1) FROM information_schema.tables WHERE table_schema IN ('crm','erp','serving')")"
check "đủ 5 DB (capstone, airflow, litellm, langfuse, agent)" test "$(psqlc "SELECT count(*) FROM pg_database WHERE datname IN ('capstone','airflow','litellm','langfuse','agent')")" = 5
check "publication day28_publication có 3 bảng" test "$(psqlc "SELECT count(*) FROM pg_publication_tables WHERE pubname='day28_publication'")" = 3
check "agent_app KHÔNG được UPDATE erp.credit_requests" test "$(psqlc "SELECT has_table_privilege('agent_app','erp.credit_requests','UPDATE')")" = f
check "agent_app được INSERT erp.credit_requests" test "$(psqlc "SELECT has_table_privilege('agent_app','erp.credit_requests','INSERT')")" = t

echo "-- MinIO"
buckets=$(docker compose run --rm -T --no-deps minio-init 2>/dev/null | grep '^\[' | awk '{print $NF}' | tr -d '/' | sort | tr '\n' ' ')
echo "   buckets: $buckets"
check "đủ 3 bucket lake, artifacts, langfuse" test "$buckets" = "artifacts lake langfuse "

echo "-- Qdrant"
c_nokey=$(curl -s -o /dev/null -w '%{http_code}' $QD/collections)
c_key=$(curl -s -o /dev/null -w '%{http_code}' -H "api-key: $QDRANT_API_KEY" $QD/collections)
echo "   không api-key -> $c_nokey ; có api-key -> $c_key"
check "Qdrant từ chối khi thiếu api-key (401)" test "$c_nokey" = 401
check "Qdrant nhận api-key đúng (200)" test "$c_key" = 200

echo "-- LiteLLM"
check "/health/liveliness OK" curl -fsS -o /dev/null $LL/health/liveliness
c_bad=$(curl -s -o /dev/null -w '%{http_code}' -H 'Authorization: Bearer sk-wrong' $LL/v1/models)
echo "   key sai -> $c_bad"
check "key sai -> 401" test "$c_bad" = 401

chat=$(curl -s $LL/v1/chat/completions -H "Authorization: Bearer $LITELLM_KEY_AGENT" -H 'Content-Type: application/json' \
  -d '{"model":"llm","max_tokens":1024,"messages":[{"role":"user","content":"Trả lời đúng một từ: thủ đô của Việt Nam là gì?"}]}')
answer=$(echo "$chat" | jq -r '.choices[0].message.content // empty')
echo "   chat alias llm (model thật: $(echo "$chat" | jq -r '.model // "?"')) -> ${answer:-$(echo "$chat" | jq -c '.error.message // .' | cut -c1-200)}"
check "chat qua alias llm trả lời được" test -n "$answer"

emb=$(curl -s $LL/v1/embeddings -H "Authorization: Bearer $LITELLM_KEY_PIPELINE" -H 'Content-Type: application/json' \
  -d '{"model":"embed","input":["Ai được phê duyệt hạn mức tín dụng?"]}')
dim=$(echo "$emb" | jq '.data[0].embedding | length' 2>/dev/null)
echo "   embed -> ${dim:-lỗi: $(echo "$emb" | cut -c1-200)} chiều"
check "POST /v1/embeddings model embed trả vector 384 chiều" test "${dim:-0}" = 384

# spend ghi theo lô ~1 phút: chờ tới khi spend log có lời gọi embed của key pipeline
echo "   chờ LiteLLM ghi spend log (tối đa 120s)..."
n=0
for _ in $(seq 24); do
  n=$(curl -s -H "Authorization: Bearer $LITELLM_MASTER_KEY" "$LL/spend/logs?api_key=$LITELLM_KEY_PIPELINE" | jq '[.[]? | select(.model_group=="embed" or .model=="embed")] | length' 2>/dev/null || echo 0)
  [ "${n:-0}" -gt 0 ] && break; sleep 5
done
echo "   spend logs embed của key pipeline: $n dòng"
check "embedding được ghi spend" test "${n:-0}" -gt 0
for k in LITELLM_KEY_AGENT LITELLM_KEY_PIPELINE; do
  curl -s -H "Authorization: Bearer $LITELLM_MASTER_KEY" "$LL/key/info?key=${!k}" | jq -r '.info | "   key \(.key_alias): spend=\(.spend) max_budget=\(.max_budget) models=\(.models|join(","))"'
done

m=$(curl -s $LL/metrics/ | grep -c '^litellm_' || true)
echo "   /metrics/ có $m dòng litellm_*"
check "/metrics/ có chuỗi litellm_*" test "$m" -gt 0

echo "-- Cổng publish (phải chỉ 127.0.0.1)"
docker compose ps --format '{{.Service}}: {{.Ports}}' | grep -v ': $'
check "không có cổng bind 0.0.0.0" bash -c "! docker compose ps --format '{{.Ports}}' | grep -q '0.0.0.0'"

echo "== CP1: $fails mục rớt"
exit $(( fails > 0 ))
