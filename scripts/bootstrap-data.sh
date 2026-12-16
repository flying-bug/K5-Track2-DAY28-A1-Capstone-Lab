#!/usr/bin/env bash
# Sau `make up`: chờ Gold công bố lần đầu và tài liệu đã embed vào Qdrant (không đợi lịch 10 phút của DAG).
# Idempotent: đã có dữ liệu thì bỏ qua.
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; . ./.env; set +a

points() { curl -s -H "api-key: $QDRANT_API_KEY" http://127.0.0.1:28107/collections/docs | jq -r '.result.points_count // 0' | tr -d '\r'; }
gold() { curl -s -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $PIPELINE_TOKEN" http://127.0.0.1:28116/publication; }

if [ "$(points)" -gt 0 ] 2>/dev/null; then
  echo "Qdrant: đã có $(points) tài liệu"
else
  echo "Qdrant: chưa có tài liệu -> kích hoạt DAG documents_qdrant"
  docker compose exec -T airflow airflow dags trigger documents_qdrant >/dev/null
fi
for i in $(seq 1 60); do
  [ "$(gold)" = 200 ] && [ "$(points)" -gt 0 ] 2>/dev/null && { echo "Gold đã công bố, Qdrant có $(points) tài liệu (sau $(( (i - 1) * 5 )) s)"; exit 0; }
  sleep 5
done
echo "!! Hết 5 phút mà Gold/Qdrant chưa sẵn sàng (gold HTTP $(gold), qdrant $(points) point). Xem Airflow: http://127.0.0.1:28102"
exit 1
