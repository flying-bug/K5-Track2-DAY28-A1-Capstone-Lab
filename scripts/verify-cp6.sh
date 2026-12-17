#!/usr/bin/env bash
# CP6 · Quan sát: Prometheus 10/10 up, SLO rule, Grafana >= 12 panel có dữ liệu, Langfuse trace agent-chat có span tool,
# tắt pipeline -> ScrapeDown firing, bật lại -> hết. Không in khóa/mật khẩu.
set -uo pipefail
cd "$(dirname "$0")/.."
set -a; . ./.env; set +a
FAIL=0
check() { local name=$1; shift; if "$@" >/dev/null 2>&1; then echo "[PASS] $name"; else echo "[FAIL] $name"; FAIL=$((FAIL+1)); fi; }
PROM=http://127.0.0.1:28106; GF=http://127.0.0.1:28105; LF=http://127.0.0.1:28109; API=http://127.0.0.1:28101
pq() { curl -s --get "$PROM/api/v1/query" --data-urlencode "query=$1"; }
alert_state() { curl -s "$PROM/api/v1/rules?type=alert" | jq -r --arg n "$1" '[.data.groups[].rules[] | select(.name==$n) | .state] | first // "missing"' | tr -d '\r'; }
echo "== CP6 · Quan sát  ($(date -u +%FT%TZ))"

echo "-- Prometheus"
pq 'up' | jq -r '.data.result[] | "   \(.metric.job) \(.metric.instance) up=\(.value[1])"' | tr -d '\r' | sort
up=$(pq 'sum(up)' | jq -r '.data.result[0].value[1]' | tr -d '\r'); total=$(pq 'count(up)' | jq -r '.data.result[0].value[1]' | tr -d '\r')
check "Prometheus $up/$total target up (cần 10/10)" test "$up/$total" = "10/10"
rules=$(curl -s "$PROM/api/v1/rules" | jq -r '[.data.groups[] | select(.name=="day28-slo") | .rules[] | .name] | join(" ")' | tr -d '\r')
echo "   rule: $rules"
check "SLO rule nạp đủ (4 recording + 5 alert)" test "$(echo "$rules" | wc -w)" = 9
st=$(alert_state PipelineStalled)
echo "   PipelineStalled lúc hệ chạy bình thường/nhàn rỗi: $st"
check "PipelineStalled không báo sai khi nhàn rỗi" test "$st" = inactive

echo "-- Grafana"
dash=$(curl -s -u "admin:$GRAFANA_ADMIN_PASSWORD" "$GF/api/dashboards/uid/day28-ops")
np=$(echo "$dash" | jq '.dashboard.panels | length' | tr -d '\r')
check "dashboard day28-ops có $np panel (>= 12)" test "$np" -ge 12
withdata=0
while IFS=$'\t' read -r title expr; do
  n=$(pq "$expr" | jq '.data.result | length' | tr -d '\r')
  [ "${n:-0}" -gt 0 ] && withdata=$((withdata+1)) || echo "   (chưa có dữ liệu) $title"
done < <(echo "$dash" | jq -r '.dashboard.panels[] | [.title, .targets[0].expr] | @tsv' | tr -d '\r')
echo "   panel có dữ liệu: $withdata/$np"
check "Grafana >= 12 panel có dữ liệu" test "$withdata" -ge 12

echo "-- Langfuse"
TOK=$(curl -s $API/auth/login -H 'Content-Type: application/json' -d "{\"username\":\"analyst\",\"password\":\"$ANALYST_PASSWORD\"}" | jq -r .access_token)
THREAD="cp6-$(date +%s)"
ACC=$(docker compose exec -T postgres psql -U postgres -d capstone -Atc "SELECT id FROM crm.accounts WHERE status='active' ORDER BY random() LIMIT 1" | tr -d '\r')
r=$(curl -s --max-time 240 $API/chat -H "Authorization: Bearer $TOK" -H 'Content-Type: application/json' -d "{\"message\":\"Hạn mức tín dụng của $ACC là bao nhiêu?\",\"thread_id\":\"$THREAD\"}")
echo "   chat $ACC -> tools=$(echo "$r" | jq -c .tool_calls)"
LFA=(-u "$LANGFUSE_PUBLIC_KEY:$LANGFUSE_SECRET_KEY")
trace=""
for _ in $(seq 1 30); do
  trace=$(curl -s "${LFA[@]}" "$LF/api/public/traces?name=agent-chat&sessionId=analyst:$THREAD&limit=1" | jq -r '.data[0].id // empty' | tr -d '\r')
  [ -n "$trace" ] && break; sleep 3
done
check "có trace agent-chat với sessionId analyst:$THREAD" test -n "$trace"
obs=$(curl -s "${LFA[@]}" "$LF/api/public/observations?traceId=$trace&limit=100")
echo "   observation: $(echo "$obs" | jq -r '[.data[] | "\(.type):\(.name)"] | unique | join(", ")' | tr -d '\r' | cut -c1-300)"
check "trace có span TOOL read_crm" bash -c "[[ \$(echo '$(echo "$obs" | jq -c '[.data[] | select(.type=="TOOL") | .name]')' ) == *read_crm* ]]"
check "trace có span LLM (GENERATION)" test "$(echo "$obs" | jq '[.data[] | select(.type=="GENERATION")] | length')" -gt 0
ll=$(echo "$obs" | jq '[.data[] | select(.type=="GENERATION" and (.name|startswith("litellm")))] | length')
check "generation của LiteLLM nằm TRONG trace agent-chat (nối bằng traceparent): $ll" test "$ll" -gt 0
full="$(curl -s "${LFA[@]}" "$LF/api/public/traces/$trace")$obs"
leak=0; for v in JWT_SECRET LITELLM_KEY_AGENT LITELLM_MASTER_KEY A2A_TOKEN SANDBOX_TOKEN ANALYST_PASSWORD APP_DB_PASSWORD; do
  [[ "$full" == *"${!v}"* ]] && leak=1; done
[[ "$full" == *"$TOK"* ]] && leak=1
check "trace không chứa khóa/mật khẩu/JWT" test "$leak" = 0

echo "-- Alert: tắt pipeline -> ScrapeDown firing; bật lại -> hết"
docker compose stop pipeline >/dev/null 2>&1
t0=$(date +%s); st=""
for _ in $(seq 1 40); do st=$(alert_state ScrapeDown); [ "$st" = firing ] && break; sleep 5; done
echo "   sau $(( $(date +%s) - t0 )) s: ScrapeDown=$st ; $(pq 'ALERTS{alertname="ScrapeDown",alertstate="firing"}' | jq -r '[.data.result[].metric.job] | join(",")' | tr -d '\r')"
check "ScrapeDown firing khi pipeline tắt" test "$st" = firing
docker compose start pipeline >/dev/null 2>&1
t0=$(date +%s)
for _ in $(seq 1 40); do st=$(alert_state ScrapeDown); [ "$st" = inactive ] && break; sleep 5; done
echo "   bật lại sau $(( $(date +%s) - t0 )) s: ScrapeDown=$st"
check "ScrapeDown hết khi pipeline chạy lại" test "$st" = inactive
echo "   (PipelineStalled cần 15 phút không có bronze ok mới firing: thử tay bằng cách tạm dừng DAG lakehouse_cdc)"

echo "== CP6: $FAIL mục rớt"
exit $FAIL
