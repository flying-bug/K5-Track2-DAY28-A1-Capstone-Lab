#!/bin/bash
# Đăng ký (hoặc cập nhật) connector Debezium: PUT /config là idempotent. Chờ connector + task RUNNING rồi thoát 0.
set -euo pipefail
URL=http://connect:8083
curl -fsS -X PUT -H 'Content-Type: application/json' --data @/cfg/vin-cdc.json "$URL/connectors/vin-cdc/config" >/dev/null
echo "register-cdc: đã PUT cấu hình vin-cdc"
for _ in $(seq 60); do
  s=$(curl -fsS "$URL/connectors/vin-cdc/status" || true)
  if echo "$s" | grep -q '"tasks":\[{[^]]*"state":"RUNNING"' && echo "$s" | grep -q '"connector":{"state":"RUNNING"'; then
    echo "register-cdc: connector + task RUNNING"; exit 0
  fi
  if echo "$s" | grep -q '"state":"FAILED"'; then echo "register-cdc: FAILED: $s"; exit 1; fi
  sleep 2
done
echo "register-cdc: hết giờ chờ RUNNING: $s"; exit 1
