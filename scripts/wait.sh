#!/usr/bin/env bash
# Chờ mọi service sẵn sàng (thay cho `compose up --wait`, vốn treo với service chạy một lần).
# healthy = có healthcheck và healthy | không có healthcheck và running | đã thoát mã 0 (one-shot).
set -euo pipefail
cd "$(dirname "$0")/.."
TIMEOUT=${WAIT_TIMEOUT:-900}
start=$(date +%s)

while :; do
  pending=""
  while IFS='|' read -r svc state health code; do
    case "$state/$health" in
      running/healthy|running/) ;;
      exited/*) [ "$code" = "0" ] || { echo "!! $svc thoát mã $code"; docker compose logs --tail 30 "$svc"; exit 1; } ;;
      *) pending="$pending $svc($state${health:+/$health})" ;;
    esac
  done < <(docker compose ps -a --format '{{.Service}}|{{.State}}|{{.Health}}|{{.ExitCode}}')

  [ -z "$pending" ] && { echo "Tất cả service sẵn sàng sau $(( $(date +%s) - start ))s"; exit 0; }
  (( $(date +%s) - start > TIMEOUT )) && { echo "!! Hết giờ chờ:$pending"; exit 1; }
  echo "đang chờ:$pending"
  sleep 5
done
