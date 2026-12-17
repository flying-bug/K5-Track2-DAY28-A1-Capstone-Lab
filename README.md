# Capstone Day 28 · Trợ lý dữ liệu nội bộ — bài làm của Đỗ Duy Bộ

Nền tảng "trợ lý dữ liệu nội bộ" chạy bằng Docker Compose: CRM/ERP trên Postgres -> CDC (Debezium, Kafka) -> lakehouse Delta trên MinIO (Airflow điều phối, contract, lineage) -> agent tiếng Việt (LangChain + LangGraph) gọi công cụ qua gateway LiteLLM và 3 MCP server, có duyệt người trước khi ghi, sandbox chạy Python, research agent A2A, quan sát bằng Prometheus/Grafana/Langfuse.

- Đề bài gốc: [SPEC.md](SPEC.md) (đặc tả trong [docs/](docs/), [pseudocode/](pseudocode/), [guides/](guides/)).
- Nhật ký từng bước, lỗi đã gặp: [WORKLOG.md](WORKLOG.md). Báo cáo: [submission/REPORT.md](submission/REPORT.md). Bằng chứng: [evidence/](evidence/).
- Thành viên: [TEAM.md](TEAM.md) (làm một mình, theo yêu cầu của giảng viên).

## Chạy từ máy trống

Yêu cầu: Docker Desktop >= 12 GiB RAM, 6 CPU, ~50 GB đĩa trống; `make`, `bash`, `openssl`, `jq`, `curl`, Python 3.10+ (chỉ để chạy `make test`). Windows: dùng Git Bash.

```bash
git clone https://github.com/flying-bug/K5-Track2-DAY28-A1-Capstone-Lab.git && cd K5-Track2-DAY28-A1-Capstone-Lab
printf 'LLM_API_KEY=<key của bạn>\nLLM_MODEL=gemini/gemini-3.5-flash-lite\n' > .llm.env && chmod 600 .llm.env
make up        # sinh .env (secret ngẫu nhiên), tải mô hình embedding, build image, dựng 22 service, chờ sẵn sàng, tạo virtual key LiteLLM
make test      # 10 case chấp nhận gọi POST /chat thật (~8–12 phút)
make verify    # tự kiểm CP1..CP6, ghi evidence/
make demo      # demo end-to-end ~1 phút: đổi CRM -> Gold tăng version -> hỏi -> tạo yêu cầu + duyệt -> trace
```

`LLM_MODEL` theo cú pháp LiteLLM, đổi nhà cung cấp tùy ý (vd `openrouter/anthropic/claude-haiku-4.5`, `anthropic/claude-haiku-4-5`, `openai/gpt-4o-mini`). Khóa chỉ nằm trong `.llm.env` (gitignored), chỉ LiteLLM đọc.

Lệnh khác: `make status`, `make stop`, `make reseed SEED=29`, `make down-volumes` (xóa toàn bộ dữ liệu).

## Cổng (bind 127.0.0.1)

| Cổng | Service | Ghi chú |
|---|---|---|
| 28101 | agent-api | `/auth/login`, `/chat`, `/chat/resume`, `/threads/{id}`, `/tools/call`, `/sandbox/probe`, `/metrics` |
| 28102 | Airflow | user `admin`, mật khẩu `AIRFLOW_ADMIN_PASSWORD` trong `.env` |
| 28103 / 28104 | MinIO API / console | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` |
| 28105 | Grafana | `admin` / `GRAFANA_ADMIN_PASSWORD`; dashboard `Day28 · Vận hành trợ lý dữ liệu` |
| 28106 | Prometheus | targets, alerts |
| 28107 | Qdrant | cần header `api-key` |
| 28108 | LiteLLM | `/v1/*`, `/mcp/`, `/metrics/` |
| 28109 | Langfuse | `admin@vin-day28.local` / `LANGFUSE_ADMIN_PASSWORD` |
| 28111 | research-agent (A2A) | agent card công khai, POST cần `A2A_TOKEN` |
| 28112 / 28113 / 28114 | mcp-data / mcp-knowledge / mcp-actions | streamable HTTP `/mcp`, JWT |
| 28115 | Kafka Connect (Debezium) | |
| 28116 | pipeline | bearer `PIPELINE_TOKEN` |

Không publish: postgres, kafka, vllm-embedding (mạng nội bộ `models`), sandbox-runner (mạng nội bộ `sandbox-net`), clickhouse, redis, langfuse-worker.

## Cấu trúc

```
compose.yaml          22 service + job khởi tạo, mem_limit, healthcheck, 5 mạng
Makefile              env / models / up / test / verify / stop / status / reseed / down-volumes
scripts/              init-env.sh, wait.sh, litellm-keys.sh, verify-cp1..6.sh
infra/                postgres init, minio (build từ source), connect, litellm, prometheus, grafana, seed
services/pipeline/    FastAPI + DuckDB + delta-rs: bronze/silver/contract/gold/publish, docs -> Qdrant, lineage
services/tools/       auth (JWT), mcp_data / mcp_knowledge / mcp_actions, research_agent (A2A), agent_api, sandbox_runner
dags/                 lakehouse_cdc (mỗi phút), documents_qdrant (10 phút)
contracts/            contract kiểu ODCS v3 cho Silver và tài liệu
data/                 bộ sinh dữ liệu xác định, 43 tài liệu chính sách
tests/acceptance.py   10 case chấp nhận (make test)
```

## Vai trò

Làm một mình (giảng viên cho phép), đảm nhận cả 6 vai: Platform, Data, Gateway/Tools, Agent, Observability, Tích hợp/Báo cáo. Chi tiết trong [TEAM.md](TEAM.md).
