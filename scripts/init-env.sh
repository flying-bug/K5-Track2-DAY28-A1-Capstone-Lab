#!/usr/bin/env bash
# Sinh .env với secret ngẫu nhiên. Idempotent: chỉ thêm biến còn thiếu, không đổi giá trị đã có.
set -euo pipefail
cd "$(dirname "$0")/.."

touch .env
chmod 600 .env 2>/dev/null || true

rand() { openssl rand -hex 16; }

add() { # add NAME VALUE  (chỉ khi NAME chưa có trong .env)
  grep -q "^$1=" .env || { echo "$1=$2" >> .env; echo "  + $1"; }
}

for v in PG_ADMIN_PASSWORD CDC_PASSWORD INGEST_DB_PASSWORD APP_DB_PASSWORD AIRFLOW_DB_PASSWORD \
         LITELLM_DB_PASSWORD LANGFUSE_DB_PASSWORD AGENT_DB_PASSWORD MINIO_ROOT_PASSWORD QDRANT_API_KEY \
         JWT_SECRET PIPELINE_TOKEN SANDBOX_TOKEN A2A_TOKEN ANALYST_PASSWORD VIEWER_PASSWORD AIRFLOW_ADMIN_PASSWORD AIRFLOW_SECRET_KEY; do
  add "$v" "$(rand)"
done
add MINIO_ROOT_USER lakeadmin
# LiteLLM yêu cầu key bắt đầu bằng "sk-"
add LITELLM_MASTER_KEY "sk-$(rand)"
add LITELLM_KEY_AGENT "sk-$(rand)"
add LITELLM_KEY_RESEARCH "sk-$(rand)"
add LITELLM_KEY_PIPELINE "sk-$(rand)"
add LITELLM_KEY_KNOWLEDGE "sk-$(rand)"
# CP6 quan sát
for v in CLICKHOUSE_PASSWORD REDIS_PASSWORD LANGFUSE_SALT LANGFUSE_NEXTAUTH_SECRET LANGFUSE_ADMIN_PASSWORD GRAFANA_ADMIN_PASSWORD; do
  add "$v" "$(rand)"
done
add LANGFUSE_ENCRYPTION_KEY "$(openssl rand -hex 32)"   # Langfuse yêu cầu đúng 64 ký tự hex
add LANGFUSE_PUBLIC_KEY "pk-lf-$(rand)"
add LANGFUSE_SECRET_KEY "sk-lf-$(rand)"

if [ ! -f .llm.env ]; then
  echo "!! Chưa có .llm.env. Tạo file này (không commit) với nội dung:"
  echo "   LLM_API_KEY=<key nhà cung cấp>"
  echo "   LLM_MODEL=<vd openrouter/anthropic/claude-haiku-4.5>"
fi
