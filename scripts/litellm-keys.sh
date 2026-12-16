#!/usr/bin/env bash
# Đăng ký virtual key LiteLLM cho từng service, có ngân sách. Idempotent: key đã có thì bỏ qua.
# Giá trị key sinh sẵn trong .env (init-env.sh) nên service đọc được mà không cần gọi API.
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; . ./.env; set +a
URL=${LITELLM_URL:-http://127.0.0.1:28108}
AUTH="Authorization: Bearer $LITELLM_MASTER_KEY"

ensure_key() { # ensure_key KEY ALIAS BUDGET MODELS_JSON
  if curl -fsS -o /dev/null -H "$AUTH" "$URL/key/info?key=$1" 2>/dev/null; then
    echo "  = key $2 đã có"
  else
    curl -fsS -o /dev/null -H "$AUTH" -H 'Content-Type: application/json' "$URL/key/generate" \
      -d "{\"key\":\"$1\",\"key_alias\":\"$2\",\"max_budget\":$3,\"models\":$4}"
    echo "  + key $2 (max_budget $3 USD, models $4)"
  fi
}

ensure_key "$LITELLM_KEY_AGENT"     agent-api      1.0 '["llm","embed"]'
ensure_key "$LITELLM_KEY_RESEARCH"  research-agent 0.5 '["llm","embed"]'
ensure_key "$LITELLM_KEY_PIPELINE"  pipeline       0.1 '["embed"]'
ensure_key "$LITELLM_KEY_KNOWLEDGE" mcp-knowledge  0.1 '["embed"]'

# agent-api lấy công cụ qua LiteLLM /mcp: cấp quyền 3 MCP server cho key (update mỗi lần: idempotent)
curl -fsS -o /dev/null -H "$AUTH" -H 'Content-Type: application/json' "$URL/key/update" \
  -d "{\"key\":\"$LITELLM_KEY_AGENT\",\"object_permission\":{\"mcp_servers\":[\"mcp_data\",\"mcp_knowledge\",\"mcp_actions\"]}}"
echo "  = key agent-api được dùng MCP: mcp_data, mcp_knowledge, mcp_actions"
