#!/usr/bin/env bash
# Demo end-to-end (RUBRIC F): đổi CRM -> CDC -> Gold tăng version -> hỏi agent -> tạo yêu cầu + người duyệt -> trace Langfuse.
# Chạy: make demo  (hoặc DEMO_ACC=C-1001 make demo). Cuối demo trả dữ liệu về như cũ.
set -uo pipefail
cd "$(dirname "$0")/.."
set -a; . ./.env; set +a
API=http://127.0.0.1:28101; PL=http://127.0.0.1:28116; LF=http://127.0.0.1:28109
step() { echo; echo "== $*"; }
psqlc() { docker compose exec -T postgres psql -U postgres -d capstone -Atc "$1" | tr -d '\r'; }
pget()  { curl -s -H "Authorization: Bearer $PIPELINE_TOKEN" "$PL$1"; }
chat()  { curl -s --max-time 300 "$API$1" -H "Authorization: Bearer $TOK" -H 'Content-Type: application/json' -d "$2"; }
vnd()   { echo "$1" | sed ':a;s/\B[0-9]\{3\}\>/.&/;ta'; }   # 120000000 -> 120.000.000

ACC=${DEMO_ACC:-$(psqlc "SELECT id FROM crm.accounts WHERE status='active' AND credit_vnd >= 20000000 ORDER BY random() LIMIT 1")}
OLD=$(psqlc "SELECT credit_vnd FROM crm.accounts WHERE id='$ACC'")
NEW=$((OLD - 10000000)); AMT=$(( (RANDOM % 30 + 11) * 10000000 )); TH="demo-$(date +%s)"
TOK=$(curl -s $API/auth/login -H 'Content-Type: application/json' \
  -d "{\"username\":\"analyst\",\"password\":\"$ANALYST_PASSWORD\"}" | jq -r .access_token | tr -d '\r')

step "1. Trạng thái trước: khách $ACC"
V0=$(pget /publication | jq -r .gold_version | tr -d '\r')
echo "   Gold version $V0 ; /facts/$ACC: $(pget /facts/$ACC | jq -c '{credit_vnd, gold_version}')"

step "2. Đổi hạn mức trong CRM (Postgres nguồn): $(vnd $OLD) -> $(vnd $NEW) VND"
psqlc "UPDATE crm.accounts SET credit_vnd=$NEW, updated_at=now() WHERE id='$ACC'" >/dev/null; t0=$SECONDS
until [ "$(pget /facts/$ACC | jq -r .credit_vnd | tr -d '\r')" = "$NEW" ]; do
  (( SECONDS - t0 > 240 )) && { echo "   [LỖI] Gold chưa đổi sau 240 s"; break; }; sleep 3; done
echo "   sau $((SECONDS - t0)) s: Gold version $V0 -> $(pget /publication | jq -r .gold_version | tr -d '\r') ; /facts: $(pget /facts/$ACC | jq -c '{credit_vnd, gold_version}')"

step "3. Hỏi agent (analyst)"
r=$(chat /chat "{\"message\":\"Hạn mức tín dụng hiện tại của $ACC là bao nhiêu?\",\"thread_id\":\"$TH\"}")
echo "   công cụ: $(echo "$r" | jq -c .tool_calls)"; echo "$r" | jq -r .answer | sed 's/^/   > /'

step "4. Tạo yêu cầu nâng hạn mức $(vnd $AMT) VND -> agent dừng chờ người duyệt"
r=$(chat /chat "{\"message\":\"Tạo yêu cầu nâng hạn mức $(vnd $AMT) VND cho $ACC, lý do: demo mở rộng kinh doanh.\",\"thread_id\":\"$TH\"}")
echo "   status=$(echo "$r" | jq -r .status) ; chờ duyệt: $(echo "$r" | jq -c .interrupt)"
r=$(chat /chat/resume "{\"thread_id\":\"$TH\",\"approve\":true}")
echo "   analyst duyệt -> status=$(echo "$r" | jq -r .status)"; echo "$r" | jq -r .answer | sed 's/^/   > /'
echo "   ERP: $(psqlc "SELECT id || ' ' || status || ' ' || requested_vnd FROM erp.credit_requests WHERE account_id='$ACC' AND requested_vnd=$AMT")"

step "5. Trace trên Langfuse"
LFA=(-u "$LANGFUSE_PUBLIC_KEY:$LANGFUSE_SECRET_KEY"); traces=""
sleep 10   # Langfuse ghi nền, observation tới sau trace vài giây
for _ in $(seq 1 20); do   # 3 lượt: hỏi, tạo yêu cầu, duyệt
  traces=$(curl -s "${LFA[@]}" "$LF/api/public/traces?name=agent-chat&sessionId=analyst:$TH&limit=10" | jq -r '.data | sort_by(.timestamp) | .[].id' | tr -d '\r')
  [ "$(echo "$traces" | grep -c .)" -ge 3 ] && break; sleep 3; done
proj=$(curl -s "${LFA[@]}" "$LF/api/public/projects" | jq -r '.data[0].id' | tr -d '\r')
for t in $traces; do
  echo "   trace $t: $(curl -s "${LFA[@]}" "$LF/api/public/observations?traceId=$t&limit=100" | jq -r '[.data[] | select(.type=="TOOL" or .type=="GENERATION") | "\(.type):\(.name)"] | unique | join(", ")' | tr -d '\r')"
done
echo "   mở: $LF/project/$proj/sessions/analyst:$TH"

step "6. Trả dữ liệu về như cũ"
psqlc "DELETE FROM erp.credit_requests WHERE account_id='$ACC' AND requested_vnd=$AMT" >/dev/null
psqlc "UPDATE crm.accounts SET credit_vnd=$OLD, updated_at=now() WHERE id='$ACC'" >/dev/null
echo "   $ACC credit_vnd = $(vnd $OLD) (Gold cập nhật ở lượt CDC kế tiếp) ; đã xóa yêu cầu demo"
