#!/usr/bin/env bash
# Tự kiểm CP2 theo guides/PHASES.md. In PASS/FAIL từng mục, không in secret. Thoát 1 nếu có mục rớt.
set -uo pipefail
export MSYS_NO_PATHCONV=1   # Git Bash trên Windows: không đổi /opt/kafka/... thành C:/Program Files/Git/...
cd "$(dirname "$0")/.."
SEED=$(grep -s '^DATA_SEED=' .env | cut -d= -f2); SEED=${SEED:-28}
CN=http://127.0.0.1:28115
fails=0
ok()   { echo "[PASS] $*"; }
bad()  { echo "[FAIL] $*"; fails=$((fails+1)); }
check() { local d=$1; shift; if "$@"; then ok "$d"; else bad "$d"; fi; }
psqlc() { docker compose exec -T postgres psql -U postgres -d capstone -Atc "$1"; }
kbin()  { docker compose exec -T kafka /opt/kafka/bin/"$@"; }
end_offset() { kbin kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic "$1" | awk -F: '{s+=$3} END {print s+0}'; }

echo "== CP2 · Dữ liệu và CDC  ($(date -u +%Y-%m-%dT%H:%M:%SZ))"

echo "-- Bộ sinh dữ liệu xác định (seed=$SEED)"
gen() { docker compose run --rm -T --no-deps seed-loader python generate.py --seed "$1" 2>/dev/null | sha256sum | cut -c1-64; }
h1=$(gen "$SEED"); h2=$(gen "$SEED"); h3=$(gen $((SEED + 1)))
loaded=$(psqlc "SELECT sha256 FROM public.seed_meta ORDER BY loaded_at DESC LIMIT 1")
echo "   lần 1: $h1"; echo "   lần 2: $h2"; echo "   seed+1: $h3"; echo "   đã nạp: $loaded"
check "hai lần chạy cùng seed -> cùng checksum" test "$h1" = "$h2"
check "seed khác -> checksum khác" test "$h1" != "$h3"
check "dữ liệu trong Postgres là đúng bản sinh từ seed này" test "$h1" = "$loaded"

echo "-- Postgres nguồn"
na=$(psqlc "SELECT count(*) FROM crm.accounts"); no=$(psqlc "SELECT count(*) FROM erp.orders"); nr=$(psqlc "SELECT count(*) FROM erp.credit_requests")
echo "   crm.accounts=$na erp.orders=$no erp.credit_requests=$nr"
psqlc "SELECT '   ' || segment || ': ' || count(*) || ' khách, hạn mức ' || min(credit_vnd)/1000000 || '-' || max(credit_vnd)/1000000 || ' triệu' FROM crm.accounts GROUP BY segment ORDER BY 1"
echo "   vùng: $(psqlc "SELECT string_agg(region || '=' || n, ', ' ORDER BY region) FROM (SELECT region, count(*) n FROM crm.accounts GROUP BY 1) t")"
check "quy mô >= 200 khách, 2000 đơn, 300 yêu cầu" test "$na" -ge 200 -a "$no" -ge 2000 -a "$nr" -ge 300
check "8 vùng" test "$(psqlc "SELECT count(DISTINCT region) FROM crm.accounts")" = 8
over=$(psqlc "SELECT count(*) FROM crm.accounts WHERE credit_vnd > CASE segment WHEN 'sme' THEN 400000000 WHEN 'mid' THEN 2000000000 ELSE 10000000000 END")
check "dữ liệu sinh ra tôn trọng trần hạn mức theo phân khúc (vượt trần: $over)" test "$over" = 0
check "số tiền là bội của 1.000.000" test "$(psqlc "SELECT (SELECT count(*) FROM crm.accounts WHERE credit_vnd % 1000000 <> 0) + (SELECT count(*) FROM erp.orders WHERE amount_vnd % 1000000 <> 0)")" = 0

echo "-- Debezium"
st=$(curl -s $CN/connectors/vin-cdc/status)
echo "   $(echo "$st" | jq -c '{connector: .connector.state, tasks: [.tasks[].state]}')"
check "connector vin-cdc RUNNING" test "$(echo "$st" | jq -r '.connector.state')" = RUNNING
check "task RUNNING" test "$(echo "$st" | jq -r '[.tasks[].state] | unique | join(",")')" = RUNNING
check "mật khẩu không lộ qua REST (chỉ thấy \${env:...})" test "$(curl -s $CN/connectors/vin-cdc/config | jq -r '."database.password"')" = '${env:CDC_PASSWORD}'

echo "-- Kafka"
topics=$(kbin kafka-topics.sh --bootstrap-server localhost:9092 --list | grep '^vin\.' | sort | tr '\n' ' ')
echo "   topic vin.*: $topics"
check "đủ 3 topic vin.crm.accounts, vin.erp.credit_requests, vin.erp.orders" test "$topics" = "vin.crm.accounts vin.erp.credit_requests vin.erp.orders "
for t in vin.crm.accounts:$na vin.erp.orders:$no vin.erp.credit_requests:$nr; do
  topic=${t%%:*}; want=${t##*:}
  snap=$(kbin kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic "$topic" --from-beginning --timeout-ms 15000 2>/dev/null | grep -c '"op":"r"')
  echo "   $topic: $snap sự kiện snapshot (op=r), nguồn $want dòng, end offset $(end_offset "$topic")"
  check "snapshot $topic đủ dòng" test "$snap" -ge "$want"
done

echo "-- Thay đổi nguồn -> sự kiện CDC"
read -r acc credit < <(psqlc "SELECT id, credit_vnd FROM crm.accounts ORDER BY id LIMIT 1" | tr '|' ' ')
new=$(( credit >= 1000000 ? credit - 1000000 : credit + 1000000 ))
before=$(end_offset vin.crm.accounts)
t0=$(date +%s%N)
psqlc "UPDATE crm.accounts SET credit_vnd = $new, updated_at = now() WHERE id = '$acc'" >/dev/null
after=$before
for _ in $(seq 60); do after=$(end_offset vin.crm.accounts); [ "$after" -gt "$before" ] && break; sleep 0.5; done
ms=$(( ($(date +%s%N) - t0) / 1000000 ))
echo "   UPDATE $acc credit_vnd $credit -> $new ; offset $before -> $after sau ${ms} ms"
check "sự kiện xuất hiện trong topic trong vài giây" test "$after" -gt "$before" -a "$ms" -lt 10000
ev=$(kbin kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic vin.crm.accounts --partition 0 --offset "$before" --max-messages 1 --property print.key=true --timeout-ms 10000 2>/dev/null)
echo "   sự kiện: $(echo "$ev" | cut -f2- | jq -c '{op, id: .after.id, credit_vnd: .after.credit_vnd, source_ms: .source.ts_ms}')"
check "sự kiện là op=u với credit_vnd mới" test "$(echo "$ev" | cut -f2- | jq -r '"\(.op) \(.after.credit_vnd)"')" = "u $new"
psqlc "UPDATE crm.accounts SET credit_vnd = $credit, updated_at = now() WHERE id = '$acc'" >/dev/null
echo "   đã trả $acc về credit_vnd=$credit"

echo "== CP2: $fails mục rớt"
exit $(( fails > 0 ))
