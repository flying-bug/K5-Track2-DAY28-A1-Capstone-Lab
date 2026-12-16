#!/usr/bin/env bash
# Tự kiểm CP3 (5 bài tự kiểm trong guides/PHASES.md) qua đường thật: sửa Postgres -> CDC -> Airflow -> pipeline.
# Không hardcode ID: khách thử nghiệm chọn từ DB. Dữ liệu được trả về như cũ sau mỗi bài.
set -uo pipefail
cd "$(dirname "$0")/.."
set -a; . ./.env; set +a
PL=http://127.0.0.1:28116; AF=http://127.0.0.1:28102/api/v1; LL=http://127.0.0.1:28108; QD=http://127.0.0.1:28107
fails=0
ok()   { echo "[PASS] $*"; }
bad()  { echo "[FAIL] $*"; fails=$((fails+1)); }
check() { local d=$1; shift; if "$@"; then ok "$d"; else bad "$d"; fi; }
psqlc() { docker compose exec -T postgres psql -U postgres -d capstone -Atc "$1"; }
pget()  { curl -s -H "Authorization: Bearer $PIPELINE_TOKEN" "$PL$1"; }
pcode() { curl -s -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $PIPELINE_TOKEN" "$PL$1"; }
ppost() { curl -s -X POST -H "Authorization: Bearer $PIPELINE_TOKEN" -H 'Content-Type: application/json' -d "${2:-{\}}" "$PL/steps/$1"; }
af()    { curl -s -u "admin:$AIRFLOW_ADMIN_PASSWORD" -H 'Content-Type: application/json' "$AF$1" "${@:2}"; }
gold_v() { pget /publication | jq -r '.gold_version // -1'; }
# wait_for TIMEOUT_S CMD...: lặp mỗi 5 s tới khi CMD đúng; trả 1 nếu hết giờ
wait_for() { local t=$1; shift; local s=$SECONDS; until "$@"; do (( SECONDS - s > t )) && return 1; sleep 5; done; }
# trạng thái task của lượt DAG lakehouse_cdc mới nhất bắt đầu sau mốc $1 (ISO UTC) có task $2 ở trạng thái khác none
task_after() {
  af "/dags/lakehouse_cdc/dagRuns?order_by=-start_date&limit=10" | jq -r --arg t "$1" '.dag_runs[] | select(.start_date > $t) | .dag_run_id' | tr -d '\r' |
  while read -r run; do
    st=$(af "/dags/lakehouse_cdc/dagRuns/$(jq -rn --arg r "$run" '$r|@uri')/taskInstances" | jq -r --arg k "$2" '.task_instances[] | select(.task_id==$k) | .state')
    [ -n "$st" ] && [ "$st" != null ] && [ "$st" != skipped ] && { echo "$run $st"; break; }
  done
}
utcnow() { date -u +%Y-%m-%dT%H:%M:%S; }

echo "== CP3 · Lakehouse + Airflow  ($(date -u +%Y-%m-%dT%H:%M:%SZ))"

echo "-- Dịch vụ và DAG"
check "pipeline /health" curl -fsS -o /dev/null $PL/health
check "pipeline từ chối khi thiếu token (401)" test "$(curl -s -o /dev/null -w '%{http_code}' $PL/publication)" = 401
dags=$(af "/dags" | jq -r '[.dags[] | "\(.dag_id)(paused=\(.is_paused))"] | join(" ")')
echo "   Airflow DAGs: $dags"
check "có 2 DAG lakehouse_cdc, documents_qdrant đang bật" bash -c "[[ '$dags' == *'documents_qdrant(paused=false)'* && '$dags' == *'lakehouse_cdc(paused=false)'* ]]"
echo "   chờ Gold được công bố lần đầu (tối đa 300 s)..."
wait_for 300 bash -c "[ \$(curl -s -H 'Authorization: Bearer $PIPELINE_TOKEN' $PL/publication | jq -r '.gold_version // -1') -ge 0 ]"
echo "   publication: $(pget /publication | jq -c '{gold_version, published_at, accounts, cdc_delay_seconds}')"
check "đã có Gold công bố" test "$(gold_v)" -ge 0
echo "   bảng Delta: $(pget /tables | jq -c 'to_entries | map("\(.key)=v\(.value.version)/\(.value.rows)") | join(" ")')"
nl=$(pget "/lineage/events?limit=200" | jq 'length'); kinds=$(pget "/lineage/events?limit=200" | jq -r '[.[].eventType] | unique | join(",")')
echo "   lineage: $nl sự kiện gần nhất, loại: $kinds; ví dụ: $(pget '/lineage/events?limit=200' | jq -c '[.[] | select(.eventType=="COMPLETE" and .job.name=="pipeline.gold")][0] | {job: .job.name, run: .run.runId, rowCount: .outputs[0].outputFacets.outputStatistics.rowCount}')"
check "lineage OpenLineage có START và COMPLETE" bash -c "[[ '$kinds' == *COMPLETE* && '$kinds' == *START* ]]"

echo "-- Tài liệu -> Qdrant (kích hoạt DAG documents_qdrant)"
run=$(af "/dags/documents_qdrant/dagRuns" -X POST -d "{\"dag_run_id\": \"verify_$(date +%s)\"}" | jq -r '.dag_run_id')
wait_for 240 bash -c "s=\$(curl -s -u 'admin:$AIRFLOW_ADMIN_PASSWORD' '$AF/dags/documents_qdrant/dagRuns/$run' | jq -r .state); [ \"\$s\" = success ] || [ \"\$s\" = failed ]"
echo "   lượt $run: $(af "/dags/documents_qdrant/dagRuns/$run" | jq -r .state); tasks: $(af "/dags/documents_qdrant/dagRuns/$run/taskInstances" | jq -r '[.task_instances[] | "\(.task_id)=\(.state)"] | sort | join(" ")')"
npts=$(curl -s -H "api-key: $QDRANT_API_KEY" -H 'Content-Type: application/json' -X POST $QD/collections/docs/points/count -d '{"exact":true}' | jq '.result.count')
nsrc=$(jq length data/documents/policies.json)
echo "   Qdrant docs: $npts point; nguồn: $nsrc tài liệu"
check "Qdrant collection docs đủ tài liệu" test "$npts" = "$nsrc"

echo "-- (1) Sửa nguồn -> gold_version tăng và /facts đổi"
read -r A1 C1 < <(psqlc "SELECT id, credit_vnd FROM crm.accounts WHERE credit_vnd >= 20000000 ORDER BY id LIMIT 1" | tr '|' ' ')
N1=$((C1 - 10000000)); v0=$(gold_v)
echo "   $A1: credit_vnd $C1 -> $N1 ; gold_version trước: $v0 ; /facts trước: $(pget /facts/$A1 | jq -c '{credit_vnd, gold_version}')"
psqlc "UPDATE crm.accounts SET credit_vnd = $N1, updated_at = now() WHERE id = '$A1'" >/dev/null; s=$SECONDS
wait_for 180 bash -c "[ \"\$(curl -s -H 'Authorization: Bearer $PIPELINE_TOKEN' $PL/facts/$A1 | jq -r .credit_vnd)\" = $N1 ]"
dt=$((SECONDS - s)); v1=$(gold_v)
echo "   sau ${dt}s: gold_version $v0 -> $v1 ; /facts: $(pget /facts/$A1 | jq -c '{credit_vnd, gold_version}') ; serving: $(psqlc "SELECT credit_vnd || ' @v' || gold_version FROM serving.account_features WHERE account_id='$A1'")"
check "gold_version tăng" test "$v1" -gt "$v0"
check "/facts/$A1 đổi theo nguồn trong <= 180 s" test "$(pget /facts/$A1 | jq -r .credit_vnd)" = "$N1"
check "serving.account_features khớp Gold" test "$(psqlc "SELECT credit_vnd || ':' || gold_version FROM serving.account_features WHERE account_id='$A1'")" = "$N1:$v1"

echo "-- (2) Vượt trần phân khúc -> contract chặn, Gold không đổi, có quarantine; sửa lại -> xanh"
read -r A2 C2 < <(psqlc "SELECT id, credit_vnd FROM crm.accounts WHERE segment = 'sme' ORDER BY id LIMIT 1" | tr '|' ' ')
v2=$(gold_v); t2=$(utcnow)
echo "   $A2 (sme, trần 400 triệu): credit_vnd $C2 -> 450000000 ; gold_version trước: $v2"
psqlc "UPDATE crm.accounts SET credit_vnd = 450000000, updated_at = now() WHERE id = '$A2'" >/dev/null
for _ in $(seq 48); do r=$(task_after "$t2" contract_check); [[ "$r" == *" failed" ]] && break; sleep 5; done
run2=${r%% *}
states=$(af "/dags/lakehouse_cdc/dagRuns/$(jq -rn --arg r "$run2" '$r|@uri')/taskInstances" | jq -r '[.task_instances[] | "\(.task_id)=\(.state)"] | sort | join(" ")')
echo "   lượt DAG $run2: $states"
check "contract_check = failed" bash -c "[[ '$states' == *contract_check=failed* ]]"
check "silver_to_gold = upstream_failed" bash -c "[[ '$states' == *silver_to_gold=upstream_failed* ]]"
check "contract_check không retry (try_number = 1)" test "$(af "/dags/lakehouse_cdc/dagRuns/$(jq -rn --arg r "$run2" '$r|@uri')/taskInstances/contract_check" | jq -r .try_number)" = 1
check "Gold KHÔNG đổi (gold_version giữ $v2, /facts vẫn $C2)" test "$(gold_v):$(pget /facts/$A2 | jq -r .credit_vnd)" = "$v2:$C2"
q=$(docker compose run --rm -T --no-deps --entrypoint sh minio-init -c 'mc alias set l http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && f=$(mc ls -r l/lake/quarantine/silver | tail -1 | awk "{print \$NF}") && mc cat l/lake/quarantine/silver/$f' 2>/dev/null)
echo "   quarantine mới nhất: $(echo "$q" | jq -c '{failed: [.failed[] | {check, violations, sample: .sample[0]}]}')"
check "có bản ghi quarantine chứa $A2" bash -c "echo '$q' | grep -q '$A2'"
t2b=$(utcnow)
psqlc "UPDATE crm.accounts SET credit_vnd = $C2, updated_at = now() WHERE id = '$A2'" >/dev/null
for _ in $(seq 48); do r=$(task_after "$t2b" publish); [[ "$r" == *" success" ]] && break; sleep 5; done
run3=${r%% *}
echo "   sau khi sửa, lượt $run3: $(af "/dags/lakehouse_cdc/dagRuns/$(jq -rn --arg r "$run3" '$r|@uri')/taskInstances" | jq -r '[.task_instances[] | "\(.task_id)=\(.state)"] | sort | join(" ")')"
check "sửa nguồn -> DAG xanh tới publish" bash -c "[[ '$r' == *' success' ]]"
check "Gold công bố lại đúng giá trị ($A2 = $C2)" test "$(pget /facts/$A2 | jq -r .credit_vnd)" = "$C2"

echo "-- (3) Thêm rồi xóa 1 khách -> xuất hiện rồi biến mất khỏi Gold"
A3=$(psqlc "SELECT 'C-' || (max(substr(id, 3)::int) + 1) FROM crm.accounts")
psqlc "INSERT INTO crm.accounts (id, display_name, region, segment, status, credit_vnd) VALUES ('$A3', 'Công ty TNHH Kiểm thử Xóa', 'Hà Nội', 'sme', 'active', 100000000)" >/dev/null
wait_for 180 bash -c "[ \$(curl -s -o /dev/null -w '%{http_code}' -H 'Authorization: Bearer $PIPELINE_TOKEN' $PL/facts/$A3) = 200 ]"
echo "   thêm $A3 -> /facts: $(pget /facts/$A3 | jq -c '{account_id, credit_vnd, gold_version}')"
check "khách mới xuất hiện trong Gold" test "$(pcode /facts/$A3)" = 200
psqlc "DELETE FROM crm.accounts WHERE id = '$A3'" >/dev/null
wait_for 180 bash -c "[ \$(curl -s -o /dev/null -w '%{http_code}' -H 'Authorization: Bearer $PIPELINE_TOKEN' $PL/facts/$A3) = 404 ]"
echo "   xóa $A3 -> /facts: HTTP $(pcode /facts/$A3) $(pget /facts/$A3 | jq -c .detail) ; serving: $(psqlc "SELECT count(*) FROM serving.account_features WHERE account_id='$A3'") dòng"
check "khách bị xóa biến mất khỏi Gold (404)" test "$(pcode /facts/$A3)" = 404
check "khách bị xóa biến mất khỏi serving.account_features" test "$(psqlc "SELECT count(*) FROM serving.account_features WHERE account_id='$A3'")" = 0

echo "-- (4) Chạy lại bronze (replay từ offset 0) 2 lần -> số dòng không đổi, Gold không đổi"
ppost bronze >/dev/null   # bắt kịp sự kiện mới (nếu có) trước khi đo
r0=$(pget /tables | jq '."bronze/cdc".rows'); vg=$(gold_v)
a=$(ppost bronze '{"replay": true}'); b=$(ppost bronze '{"replay": true}')
r1=$(pget /tables | jq '."bronze/cdc".rows')
echo "   bronze rows trước: $r0 ; replay #1: $(echo "$a" | jq -c '{rows, bronze_rows}') ; replay #2: $(echo "$b" | jq -c '{rows, bronze_rows}') ; sau: $r1"
check "replay 2 lần không thêm dòng" test "$r0" = "$r1" -a "$(echo "$a" | jq .rows)" = 0 -a "$(echo "$b" | jq .rows)" = 0
ppost silver >/dev/null; ppost contract >/dev/null; g=$(ppost gold)
echo "   silver -> contract -> gold thủ công sau replay: $(echo "$g" | jq -c '{changed, gold_version}')"
check "Gold không đổi sau replay" test "$(echo "$g" | jq -r .changed):$(echo "$g" | jq -r .gold_version)" = "false:$vg"

echo "-- (5) Tìm kiếm ngữ nghĩa + lọc vai trò trong Qdrant"
search() { # search "câu hỏi" '["viewer"]' -> top 3 doc_id(score)
  v=$(curl -s $LL/v1/embeddings -H "Authorization: Bearer $LITELLM_KEY_PIPELINE" -H 'Content-Type: application/json' \
      -d "$(jq -n --arg q "$1" '{model: "embed", input: [$q]}')" | jq -c '.data[0].embedding')
  curl -s -X POST $QD/collections/docs/points/search -H "api-key: $QDRANT_API_KEY" -H 'Content-Type: application/json' \
    -d "{\"vector\": $v, \"limit\": 3, \"with_payload\": [\"doc_id\", \"category\"], \"filter\": {\"must\": [{\"key\": \"min_role\", \"match\": {\"any\": $2}}]}}" |
    jq -r '[.result[] | "\(.payload.doc_id)(\(.score*1000|floor/1000))"] | join(" ")'
}
s5=$(search "Ai được phê duyệt hạn mức tín dụng?" '["viewer"]'); echo "   'Ai được phê duyệt hạn mức tín dụng?' (viewer): $s5"
check "kết quả đầu tiên là tài liệu tín dụng" bash -c "[[ '$s5' == DOC-CREDIT-* ]]"
check "tài liệu thẩm quyền phê duyệt DOC-CREDIT-03 nằm trong top 3" bash -c "[[ '$s5' == *DOC-CREDIT-03* ]]"
sv=$(search "thang điểm chấm điểm rủi ro tín dụng nội bộ" '["viewer"]'); sa=$(search "thang điểm chấm điểm rủi ro tín dụng nội bộ" '["viewer","analyst"]')
echo "   'chấm điểm rủi ro nội bộ' viewer: $sv | analyst: $sa"
check "viewer không thấy tài liệu min_role=analyst (lọc trong truy vấn Qdrant)" bash -c "[[ '$sv' != *DOC-CREDIT-06* ]]"
check "analyst thấy DOC-CREDIT-06" bash -c "[[ '$sa' == *DOC-CREDIT-06* ]]"

echo "-- Trả dữ liệu thử về như cũ"
psqlc "UPDATE crm.accounts SET credit_vnd = $C1, updated_at = now() WHERE id = '$A1'" >/dev/null
echo "   $A1 -> credit_vnd=$C1"

echo "== CP3: $fails mục rớt"
exit $(( fails > 0 ))
