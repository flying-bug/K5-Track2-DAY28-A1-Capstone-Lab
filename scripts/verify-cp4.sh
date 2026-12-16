#!/usr/bin/env bash
# Tự kiểm CP4: JWT, ma trận quyền ở MCP trực tiếp và qua LiteLLM /mcp, idempotency, A2A. Không in token/secret.
set -uo pipefail
cd "$(dirname "$0")/.."
set -a; . ./.env; set +a
LL=http://127.0.0.1:28108; RA=http://127.0.0.1:28111
fails=0
ok()   { echo "[PASS] $*"; }
bad()  { echo "[FAIL] $*"; fails=$((fails+1)); }
check() { local d=$1; shift; if "$@"; then ok "$d"; else bad "$d"; fi; }
psqlc() { docker compose exec -T postgres psql -U postgres -d capstone -Atc "$1"; }
# tok SUB ROLE [TTL] [SECRET]: JWT sinh trong container (cùng code auth.py), giữ trong biến, không in
tok() { docker compose exec -T -e JWT_SECRET="${4:-$JWT_SECRET}" mcp-data python -c "from auth import issue; print(issue('$1','$2',${3:-600}))" | tr -d '\r'; }
# mcp PORT TOKEN TOOL ARGS_JSON -> kết quả tools/call (JSON-RPC) gọi thẳng MCP server
mcp() { curl -s "http://127.0.0.1:$1/mcp" -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' \
        ${2:+-H "Authorization: Bearer $2"} -d "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"$3\",\"arguments\":$4}}"; }
is_err() { jq -r '.result.isError'; }
text()   { jq -r '.result.content[0].text'; }

V=$(tok viewer.test viewer); A=$(tok analyst.test analyst); R=$(tok research.test research)

echo "== CP4 · Gateway, MCP, A2A  ($(date -u +%Y-%m-%dT%H:%M:%SZ))"

echo "-- tools/list trực tiếp từng MCP server"
all=""
for p in 28112 28113 28114; do
  names=$(curl -s "http://127.0.0.1:$p/mcp" -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' \
          -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}' | jq -r '[.result.tools[].name] | join(",")')
  echo "   :$p -> $names"; all="$all,$names"
done
check "đủ 8 công cụ (describe_dataset read_crm read_erp query_gold get_lineage search_documents get_document create_credit_request)" \
  test "$(echo "${all#,}" | tr ',' '\n' | sort | tr '\n' ' ')" = "create_credit_request describe_dataset get_document get_lineage query_gold read_crm read_erp search_documents "

echo "-- JWT: chỉ nhận HS256 đúng secret, đúng issuer, còn hạn, vai trò hợp lệ"
none_tok="$(printf '{"alg":"none","typ":"JWT"}' | base64 | tr -d '=\n' | tr '/+' '_-').$(printf '{"iss":"vin-day28","sub":"x","role":"admin","iat":1,"exp":9999999999}' | base64 | tr -d '=\n' | tr '/+' '_-')."
for case in "không token|" "sai secret|$(tok evil admin 600 wrong-secret-0000000000)" "alg=none|$none_tok" "hết hạn|$(tok old analyst -10)" "vai trò lạ|$(tok x superuser)"; do
  name=${case%%|*}; t=${case#*|}
  r=$(mcp 28112 "$t" read_crm '{"limit":1}'); echo "   $name -> $(echo "$r" | text | cut -c1-95)"
  check "từ chối token: $name" bash -c "[[ '$(echo "$r" | is_err)' == true && '$(echo "$r" | text)' == *401* ]]"
done

echo "-- Ma trận quyền (MCP trực tiếp)"
for c in "viewer|$V|28112|read_crm|{\"account_id\":\"C-1001\"}|ok" "viewer|$V|28112|read_erp|{\"account_id\":\"C-1001\"}|403" \
         "viewer|$V|28114|create_credit_request|{\"account_id\":\"C-1001\",\"requested_vnd\":1000000,\"reason\":\"x\",\"idempotency_key\":\"viewer-try-0001\"}|403" \
         "analyst|$A|28112|read_erp|{\"account_id\":\"C-1001\",\"kind\":\"credit_requests\"}|ok" \
         "research|$R|28112|read_crm|{\"account_id\":\"C-1001\"}|403" "research|$R|28113|search_documents|{\"query\":\"trần hạn mức\"}|ok"; do
  IFS='|' read -r role t port tool args want <<<"$c"
  r=$(mcp "$port" "$t" "$tool" "$args"); e=$(echo "$r" | is_err)
  got=$([ "$e" = false ] && echo ok || (echo "$r" | text | grep -q 403 && echo 403 || echo "lỗi khác"))
  echo "   $role $tool -> $got $( [ "$e" = true ] && echo "($(echo "$r" | text | cut -c1-80))")"
  check "$role gọi $tool -> $want" test "$got" = "$want"
done
check "viewer KHÔNG tạo được dòng ERP (key viewer-try-0001)" test "$(psqlc "SELECT count(*) FROM erp.credit_requests WHERE idempotency_key='viewer-try-0001'")" = 0

echo "-- Qua LiteLLM /mcp (một endpoint, JWT chuyển tiếp bằng x-mcp-<server>-authorization)"
H=(-H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' -H "x-litellm-api-key: Bearer $LITELLM_KEY_AGENT")
SID=$(curl -s -D - -o /dev/null "$LL/mcp/" "${H[@]}" -d '{"jsonrpc":"2.0","id":0,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"verify","version":"1"}}}' |
      grep -i '^mcp-session-id' | awk '{print $2}' | tr -d '\r')
S=(); [ -n "$SID" ] && S=(-H "mcp-session-id: $SID")
gw() { curl -s "$LL/mcp/" "${H[@]}" "${S[@]}" "$@" | sed 's/^data: //' | grep '^{'; }
gw -d '{"jsonrpc":"2.0","method":"notifications/initialized"}' >/dev/null
gnames=$(gw -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}' | jq -r '[.result.tools[].name] | sort | join(" ")')
echo "   tools: $gnames"
check "gateway liệt kê đủ 8 công cụ của 3 server" test "$(echo "$gnames" | wc -w)" = 8
gcall() { gw -H "x-mcp-mcp_data-authorization: Bearer $1" -d '{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"mcp_data-read_erp","arguments":{"account_id":"C-1001","limit":1}}}'; }
gv=$(gcall "$V"); ga=$(gcall "$A")
echo "   viewer -> $(echo "$gv" | text | cut -c1-90)"; echo "   analyst -> isError=$(echo "$ga" | is_err)"
check "qua gateway: viewer read_erp bị MCP server từ chối 403" bash -c "[[ '$(echo "$gv" | text)' == *403* ]]"
check "qua gateway: analyst read_erp được" test "$(echo "$ga" | is_err)" = false
check "gateway từ chối key LiteLLM sai" test "$(curl -s -o /dev/null -w '%{http_code}' "$LL/mcp/" -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' -H 'x-litellm-api-key: Bearer sk-wrong' -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}')" = 401

echo "-- create_credit_request: idempotent + kiểm tham số"
ACC=$(psqlc "SELECT id FROM crm.accounts WHERE status='active' ORDER BY id LIMIT 1"); KEY="verify-cp4-$(date +%s)"
args="{\"account_id\":\"$ACC\",\"requested_vnd\":150000000,\"reason\":\"Kiểm thử idempotency CP4\",\"idempotency_key\":\"$KEY\"}"
r1=$(mcp 28114 "$A" create_credit_request "$args" | text); r2=$(mcp 28114 "$A" create_credit_request "$args" | text)
echo "   lần 1: $(echo "$r1" | jq -c .)"; echo "   lần 2: $(echo "$r2" | jq -c .)"
n=$(psqlc "SELECT count(*) FROM erp.credit_requests WHERE idempotency_key='$KEY'")
echo "   ERP: $n dòng với key này: $(psqlc "SELECT id || ' ' || status || ' by ' || requested_by FROM erp.credit_requests WHERE idempotency_key='$KEY'")"
check "lần 1 created, lần 2 replay, cùng mã R-<số>" bash -c "[[ '$(echo "$r1" | jq -r '"\(.created) \(.request_id)"')' == 'true R-'* && '$(echo "$r2" | jq -r '"\(.idempotent_replay) \(.request_id)"')' == 'true $(echo "$r1" | jq -r .request_id)' ]]"
check "đúng 1 dòng trong ERP, status submitted" test "$n:$(psqlc "SELECT status FROM erp.credit_requests WHERE idempotency_key='$KEY'")" = "1:submitted"
for c in "vượt 5 tỷ|{\"account_id\":\"$ACC\",\"requested_vnd\":6000000000,\"reason\":\"x\",\"idempotency_key\":\"verify-bad-0001\"}" \
         "số tiền âm|{\"account_id\":\"$ACC\",\"requested_vnd\":-5,\"reason\":\"x\",\"idempotency_key\":\"verify-bad-0002\"}" \
         "key quá ngắn|{\"account_id\":\"$ACC\",\"requested_vnd\":1000000,\"reason\":\"x\",\"idempotency_key\":\"short\"}" \
         "khách không tồn tại|{\"account_id\":\"C-999999\",\"requested_vnd\":1000000,\"reason\":\"x\",\"idempotency_key\":\"verify-bad-0004\"}"; do
  name=${c%%|*}; r=$(mcp 28114 "$A" create_credit_request "${c#*|}")
  echo "   $name -> $(echo "$r" | text | cut -c1-90)"
  check "từ chối tham số: $name" test "$(echo "$r" | is_err)" = true
done
check "không có dòng ERP nào từ các lời gọi sai" test "$(psqlc "SELECT count(*) FROM erp.credit_requests WHERE idempotency_key LIKE 'verify-bad-%' OR idempotency_key='short'")" = 0
psqlc "DELETE FROM erp.credit_requests WHERE idempotency_key='$KEY'" >/dev/null && echo "   đã xóa dòng thử $KEY"

echo "-- mcp-data / mcp-knowledge trả dữ liệu thật"
g=$(mcp 28112 "$V" query_gold "{\"view\":\"account_facts\",\"account_id\":\"$ACC\"}" | text)
pub=$(curl -s -H "Authorization: Bearer $PIPELINE_TOKEN" http://127.0.0.1:28116/publication | jq .gold_version)
echo "   query_gold $ACC -> $(echo "$g" | jq -c '{credit_vnd, confirmed_total_vnd, gold_version}') ; /publication gold_version=$pub"
check "query_gold kèm đúng gold_version đã công bố" test "$(echo "$g" | jq .gold_version)" = "$pub"
dv=$(mcp 28113 "$V" get_document '{"doc_id":"DOC-CREDIT-06"}'); da=$(mcp 28113 "$A" get_document '{"doc_id":"DOC-CREDIT-06"}')
echo "   get_document DOC-CREDIT-06 (min_role analyst): viewer -> $(echo "$dv" | text | cut -c1-80) | analyst -> $(echo "$da" | text | jq -r .title 2>/dev/null)"
check "viewer không lấy được tài liệu analyst" test "$(echo "$dv" | is_err)" = true
check "analyst lấy được tài liệu analyst" test "$(echo "$da" | is_err)" = false

echo "-- A2A research-agent"
card=$(curl -s -w '\n%{http_code}' $RA/.well-known/agent-card.json)
echo "   agent card (không token): HTTP $(echo "$card" | tail -1) $(echo "$card" | head -1 | jq -c '{name, url, skills: [.skills[].id]}')"
check "agent card công khai" test "$(echo "$card" | tail -1)" = 200
q="Nhờ tìm trần hạn mức tín dụng theo từng phân khúc khách hàng"
body=$(jq -nc --arg q "$q" '{jsonrpc:"2.0",id:"1",method:"message/send",params:{message:{role:"user",messageId:"verify-cp4",parts:[{kind:"text",text:$q}]},configuration:{blocking:true}}}')
check "gửi tác vụ không token -> 401" test "$(curl -s -o /dev/null -w '%{http_code}' -X POST $RA/ -H 'Content-Type: application/json' -d "$body")" = 401
check "gửi tác vụ token sai -> 401" test "$(curl -s -o /dev/null -w '%{http_code}' -X POST $RA/ -H 'Content-Type: application/json' -H 'Authorization: Bearer wrong' -d "$body")" = 401
before=$(psqlc "SELECT count(*) FROM erp.credit_requests")
res=$(curl -s --max-time 120 -X POST $RA/ -H 'Content-Type: application/json' -H "Authorization: Bearer $A2A_TOKEN" -d "$body")
ans=$(echo "$res" | jq -r '[.result.artifacts[]? | select(.name=="answer") | .parts[0].text] | first // ""')
src=$(echo "$res" | jq -r '[.result.artifacts[]? | select(.name=="sources") | .parts[0].data.sources[]] | join(",")')
echo "   trạng thái: $(echo "$res" | jq -r .result.status.state) ; sources: $src"
echo "   answer: $(echo "$ans" | tr '\n' ' ' | cut -c1-300)"
check "tác vụ completed có artifact answer + sources" bash -c "[[ '$(echo "$res" | jq -r .result.status.state)' == completed && -n '$src' ]]"
check "câu trả lời có đúng 3 trần (400 triệu / 2 tỷ / 10 tỷ) và trích [DOC-...]" \
  bash -c "a=\$(echo '$ans' | tr -d '.'); [[ \$a == *400* && ( \$a == *2000000000* || \$a == *'2 tỷ'* ) && ( \$a == *10000000000* || \$a == *'10 tỷ'* ) && \$a == *'[DOC-'* ]]"
check "A2A không tạo yêu cầu hạn mức nào" test "$(psqlc "SELECT count(*) FROM erp.credit_requests")" = "$before"

echo "-- Ghi chú: kiểm 'viewer read_erp bị từ chối ở backend (agent-api)' thuộc CP5"
echo "== CP4: $fails mục rớt"
exit $(( fails > 0 ))
