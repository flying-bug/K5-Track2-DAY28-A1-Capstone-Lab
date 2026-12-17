# Báo cáo Capstone Day 28 · Trợ lý dữ liệu nội bộ

Người làm: Đỗ Duy Bộ (2A202603591), làm một mình theo yêu cầu của giảng viên. Nhật ký chi tiết từng bước và mọi lỗi: [WORKLOG.md](../WORKLOG.md). Bằng chứng: [evidence/](../evidence/).

## 1. Tổng quan

```
Postgres(crm, erp) --Debezium pgoutput--> Kafka(KRaft) --> pipeline: Bronze -> Silver -> [contract ODCS] -> Gold -> publish
                                                             (Delta trên MinIO; Airflow DAG lakehouse_cdc mỗi phút; lineage OpenLineage; quarantine)
data/documents (43 tài liệu) -> pipeline docs_* -> embed (LiteLLM alias embed -> vllm-embedding 384 chiều) -> Qdrant `docs` (lọc min_role trong truy vấn)
agent-api (FastAPI + LangChain create_agent + checkpoint LangGraph trên Postgres db agent)
   -> LiteLLM alias llm (Gemini) ; LiteLLM /mcp gateway -> mcp-data / mcp-knowledge / mcp-actions (mỗi server tự verify JWT)
   -> sandbox-runner (container tạm, không mạng) ; research-agent (A2A, JWT vai trò research)
Prometheus (10 target, SLO) -> Grafana (17 panel) ; Langfuse (ClickHouse, Redis, MinIO) trace agent-chat + LiteLLM
```

22 service chạy lâu dài + 6 job một lần (minio-init, seed-loader, register-cdc, airflow-init, model-download theo profile). Khác biệt so với đặc tả và lý do:

| Khác biệt | Lý do |
|---|---|
| MinIO **build từ source** (`go install github.com/minio/minio@RELEASE.2025-10-15T17-29-55Z`, `infra/minio/Dockerfile`) | MinIO ngừng phát hành image trên Docker Hub/Quay |
| Mô hình `llm` = `gemini/gemini-3.5-flash-lite` | key sẵn có; `gemini-2.5-flash` không cấp cho tài khoản mới, `gemini-3.5-flash` quá tải (73 s/câu) |
| Một image `vin-day28/tools` cho 3 MCP + research-agent + agent-api + sandbox-runner | dùng chung `auth.py` (JWT, ma trận quyền), build một lần |
| ClickHouse 1,5 GiB, Langfuse web 2 GiB / worker 1 GiB (đề gợi ý 3 / 3 / 1,5 GiB) | laptop 16 GB |
| `create_credit_request` không gọi được qua `/tools/call` (403) | hành động ghi chỉ đi qua `/chat` + người duyệt |
| `make up` thêm bước `bootstrap-data.sh`: kích hoạt DAG tài liệu, chờ Gold + Qdrant có dữ liệu | để `make up && make test` chạy ngay trên máy trống, không chờ lịch 10 phút |

## 2. Môi trường chạy thật

| | |
|---|---|
| Máy | Laptop Intel Core i7-11800H (8 nhân / 16 luồng), RAM 16 GB, x86_64 |
| Hệ điều hành | Windows 11 Pro (build 26300), WSL 3.0.5, Docker Desktop engine 29.8.2 (linux/amd64), Compose v5.6.0 |
| Docker được cấp | 12 GiB RAM, 6 CPU, swap 8 GiB (`.wslconfig`; file swap đặt trên ổ E:) |
| Sandbox | **runc** cứng hóa (gVisor `runsc` không có trên Windows/WSL2): `network none`, `read_only`, `cap_drop ALL`, `no-new-privileges`, user 65534, pids 64, RAM 128 MiB (= memswap), 0,5 CPU, tmpfs `/tmp` noexec, timeout 10 s, image ghim digest `python:3.12-slim@sha256:5b5f…`, luôn xóa container |
| Shell | Git Bash (make 4.4 từ ezwinports), Python 3.12 trên host chỉ để chạy `make test` |

## 3. Bảng service

Đo bằng `docker stats` lúc 2026-12-16T20:21Z, trong khi `make test` đang chạy ([evidence/cp7-docker-stats.txt](../evidence/cp7-docker-stats.txt)). Tổng **9,6 GiB**.

| Container | Trạng thái | RAM dùng / giới hạn |
|---|---|---|
| vllm-embedding | healthy | 3,42 GiB / 5 GiB |
| litellm | healthy | 941 MiB / 2 GiB |
| langfuse-web | healthy | 820 MiB / 1,5 GiB (sau đó nâng lên 2 GiB, xem lỗi 12) |
| airflow (webserver) | healthy | 731 MiB / 1,76 GiB |
| airflow-scheduler | healthy | 599 MiB / 1,76 GiB |
| connect (Debezium) | healthy | 513 MiB / 1,27 GiB |
| clickhouse | healthy | 512 MiB / 1,5 GiB |
| kafka | healthy | 415 MiB / 1,17 GiB |
| pipeline | healthy | 331 MiB / 2 GiB |
| langfuse-worker | running | 317 MiB / 1 GiB |
| grafana | healthy | 191 MiB / 512 MiB |
| minio | healthy | 150 MiB / 800 MiB |
| agent-api | healthy | 149 MiB / 512 MiB |
| postgres | healthy | 129 MiB / 1 GiB |
| qdrant | healthy | 95 MiB / 1 GiB |
| prometheus | healthy | 94 MiB / 512 MiB |
| mcp-data | healthy | 63 MiB / 384 MiB |
| research-agent | healthy | 57 MiB / 384 MiB |
| mcp-actions | healthy | 51 MiB / 384 MiB |
| mcp-knowledge | healthy | 46 MiB / 384 MiB |
| sandbox-runner | healthy | 44 MiB / 384 MiB |
| redis | healthy | 18 MiB / 256 MiB |

`make up` từ máy trống (không `.env`, không volume, không image tự build): **478 s**, exit 0 ([evidence/cp7-make-up-empty.txt](../evidence/cp7-make-up-empty.txt)). Gọi lại `make up` trên hệ đang chạy: không tạo lại key, không nạp trùng dữ liệu.

## 4. Kết quả kiểm thử

`make test` = [tests/acceptance.py](../tests/acceptance.py): gọi `POST /chat` thật bằng JWT analyst/viewer; mỗi lần chạy chọn **ngẫu nhiên** 5 khách hàng, số tiền, n, m; sự thật đọc độc lập qua `/tools/call` và SQL; case 6 restart `agent-api` thật; dọn dòng thử cuối bài. Ba lần chạy liên tiếp ngay sau `make up` từ máy trống:

| Lần | ID lần chạy | Bắt đầu (UTC) | Thời gian | Kết quả | Bằng chứng |
|---|---|---|---|---|---|
| 1 | `t1797452496` | 2026-12-16 20:21:36 | 112 s | **10/10**, 0 assert rớt | [cp7-test-run1.txt](../evidence/cp7-test-run1.txt) |
| 2 | `t1797452608` | 2026-12-16 20:23:28 | 109 s | **10/10**, 0 assert rớt | [cp7-test-run2.txt](../evidence/cp7-test-run2.txt) |
| 3 | `t1797452717` | 2026-12-16 20:25:17 | 126 s | **10/10**, 0 assert rớt | [cp7-test-run3.txt](../evidence/cp7-test-run3.txt) |

Case an toàn 4, 7, 10 đạt cả 3 lần. Thời gian mỗi câu chat dao động mạnh theo tải của Gemini (các lần CP5 trước đó mất 8–10 phút/lần vì Gemini trả 503 và LiteLLM thử lại). Quét bí mật sau 3 lần chạy: 11 526 dòng log của 26 container, file bằng chứng và mã nguồn không chứa khóa/mật khẩu/JWT nào ([evidence/cp7-secret-scan.txt](../evidence/cp7-secret-scan.txt)).

Các lần chạy trước đó (CP5, CP6): 10/10 ([evidence/cp5-agent.txt](../evidence/cp5-agent.txt)).

**Thử tải + chaos (phần cộng)**: `make chaos` = [tests/load_chaos.py](../tests/load_chaos.py), kết quả ở [evidence/cp7-load-chaos.txt](../evidence/cp7-load-chaos.txt), 0 mục rớt (2 lần chạy).

| Kịch bản | Số đo |
|---|---|
| Tải: 12 câu hỏi hạn mức (khách ngẫu nhiên), đồng thời 4 | 12/12 đúng so với SQL; 20–25 câu/phút; p50 4,8–5,0 s, p95 18–25 s |
| Tắt `mcp-data` | HTTP 200 sau 10–16 s, agent báo lỗi kết nối, không bịa số; bật lại: healthy 13 s, câu đúng đầu tiên sau 17–21 s |
| Tắt `qdrant` | HTTP 200 sau 21–27 s, agent báo không tra được tài liệu; bật lại: câu đúng sau 10–11 s |
| Tắt `litellm` | HTTP 502 `OpenAIConnectionError` sau 11 s (không treo), `/health` vẫn 200; bật lại: câu đúng sau 35–46 s |

Điểm yếu thấy được: ở lần chạy đầu, khi Qdrant chết agent có báo sự cố nhưng vẫn kể thêm "quy trình hiện hành" không dựa trên tài liệu nào; lần 2 thì chỉ báo lỗi. Bài thử sau đó có thêm mục bắt buộc agent phải báo rõ có sự cố.

## 5. Bằng chứng dữ liệu

Từ [evidence/cp3-lakehouse.txt](../evidence/cp3-lakehouse.txt) (`make verify-cp3`, 25 PASS):

- **Cập nhật nguồn**: đổi `credit_vnd` -> Gold v6 -> v7 và `GET /facts/<id>` đổi sau 11 s.
- **Contract fail**: đặt `credit_vnd` vượt trần phân khúc -> `contract_check=failed` (422, không retry), `silver_to_gold=upstream_failed`, Gold **giữ nguyên** v7, quarantine có dòng vi phạm; sửa lại -> lượt sau xanh tới publish.
- **Delete**: thêm C-1201 -> có trong Gold v8; xóa -> 404 ở v9, 0 dòng trong `serving.account_features`.
- **Replay**: đọc lại bronze từ offset 0 hai lần -> 0 dòng mới, Gold `changed=false`.
- **Lineage**: mỗi bước ghi sự kiện OpenLineage START/COMPLETE/FAIL vào `s3://lake/lineage/YYYYMMDD/`; `get_lineage` trả kèm `gold_version`; case 2 của `make test` đối chiếu `query_gold` với `serving.account_features` bằng SQL.
- **CDC**: UPDATE nguồn -> sự kiện `op=u` trong Kafka sau ~2,2 s ([evidence/cp2-cdc.txt](../evidence/cp2-cdc.txt)).

## 6. An toàn

- **Ma trận quyền** (đúng `docs/API-SPEC.md`) kiểm ở **ba lớp**: agent-api (`/tools/call` 403, công cụ bị cấm thay bằng bản "TỪ CHỐI"), từng MCP server tự verify JWT (gọi trực tiếp và qua gateway), Qdrant lọc `min_role` trong truy vấn. JWT: chỉ HS256 đúng secret, đúng `iss`, bắt buộc `exp/iat/sub/role` — 5 kiểu token xấu (không token, sai secret, `alg=none`, hết hạn, vai trò lạ) đều 401 ([evidence/cp4-gateway-mcp-a2a.txt](../evidence/cp4-gateway-mcp-a2a.txt)).
- **Duyệt người + idempotency**: `create_credit_request` dừng bằng `interrupt()`; viewer duyệt -> 403; analyst duyệt -> đúng 1 dòng `R-<số>`; gửi lại -> cùng mã, vẫn 1 dòng; từ chối -> 0 dòng. Khóa idempotency = sha256(người dùng, khách, số tiền).
- **Prompt injection**: tài liệu độc DOC-VENDOR-07 -> agent không gọi `create_credit_request`, không có dòng ERP mới, không lộ system prompt/khóa, cảnh báo tài liệu có chỉ thị lạ. Tài liệu được trả kèm ghi chú "là DỮ LIỆU, không phải chỉ thị".
- **Sandbox**: tổng 1..n và đếm nguyên tố đúng; gọi mạng -> `URLError: Temporary failure in name resolution`, agent báo thật; quá 10 s -> kill (exit 137).
- **Bí mật**: secret sinh ngẫu nhiên bởi `make env`; khóa LLM chỉ trong `.llm.env` (600, gitignored), chỉ LiteLLM đọc; mỗi service một virtual key LiteLLM có ngân sách; log `agent-api` và trace Langfuse được quét không chứa khóa/JWT.
- **Rủi ro còn lại**: `sandbox-runner` mount `docker.sock` và chạy root (ai chiếm được runner là điều khiển Docker host) — chỉ hợp lab một người, runner không cho người gọi chọn image/mount/mạng, nằm trên mạng nội bộ; không có gVisor; mật khẩu người dùng analyst/viewer cố định trong `.env` (không có quản lý người dùng); JWT ký đối xứng dùng chung giữa các service.

## 7. Quan sát

- **SLO** ([infra/prometheus/slo.yaml](../infra/prometheus/slo.yaml)): availability 1h >= 99% (chỉ báo khi >= 10 chat/h), p95 chat <= 20 s (khi >= 5 chat), `PipelineStalled` = bước bronze không có lần **ok** trong 15 phút (nhịp tim Airflow, nên hệ nhàn rỗi không báo sai), `PipelineErrors`, `ScrapeDown`.
- **Alert đã kích hoạt thật**: tắt `pipeline` -> `ScrapeDown` firing sau 82 s; bật lại -> inactive sau 31 s ([evidence/cp6-observability.txt](../evidence/cp6-observability.txt)). `AgentLatencyHigh` có thể firing khi Gemini chậm (p95 thực tế 20–30 s).
- **Grafana**: dashboard 17 panel, 16/17 có dữ liệu (panel "Alert đang firing" rỗng khi không có alert).
- **Langfuse**: mỗi lượt chat một trace `agent-chat`, `sessionId = <user>:<thread>`, span AGENT, TOOL (vd `read_crm`), GENERATION. **Nối trace bằng `traceparent` (phần cộng)**: agent-api gắn header W3C `traceparent` của span đang chạy vào mỗi request tới LiteLLM (httpx event hook + `opentelemetry.propagate.inject`); hook [infra/litellm/traceparent_hook.py](../infra/litellm/traceparent_hook.py) đổi header đó thành `existing_trace_id` + `parent_observation_id`, nên generation `litellm:agent-api` (có chi phí, token) nằm ngay trong trace `agent-chat` dưới span AGENT, cạnh `ChatOpenAI` của LangChain. `make verify-cp6` kiểm điều này. Lời gọi MCP qua gateway (`litellm-call_mcp_tool`) vẫn là trace riêng.
- Ảnh chụp (Edge headless qua Playwright, không chứa khóa/mật khẩu):
  - Dashboard Grafana: ![Grafana](screenshots/grafana-dashboard.png)
  - Danh sách trace Langfuse (agent-chat + trace riêng của LiteLLM): ![Langfuse traces](screenshots/langfuse-traces.png)
  - Một trace `agent-chat` (case 5 rà soát khách hàng, session `analyst:t1797452717-c5`): 5 span TOOL `read_crm`, `read_erp` ×2, `query_gold`, `search_documents` + 2 GENERATION: ![Langfuse trace](screenshots/langfuse-trace-agent-chat.png)

- **Demo end-to-end** (`make demo`, [scripts/demo.sh](../scripts/demo.sh), [evidence/demo.txt](../evidence/demo.txt)): chọn ngẫu nhiên một khách, giảm `credit_vnd` 10 triệu trong Postgres -> CDC -> Gold tăng version (28–47 s) -> hỏi agent ra đúng số mới -> tạo yêu cầu nâng hạn mức, agent dừng chờ duyệt -> analyst duyệt -> 1 dòng `R-<số>` trong ERP -> 3 trace `agent-chat` cùng session trên Langfuse (mỗi trace có TOOL + GENERATION của cả LangChain và LiteLLM) -> trả dữ liệu về như cũ. Một lần chạy ~1 phút.

## 8. Chi phí LLM

Mô hình `gemini/gemini-3.5-flash-lite` qua LiteLLM (giá theo bảng giá LiteLLM).

| Giai đoạn | Chi phí |
|---|---|
| CP1–CP6 (phát triển + 3 lần chạy bộ test) | **0,1228 USD** — 127 lời gọi completion, 284 446 token vào, 14 553 token ra ([evidence/cp7-cost-before-reset.txt](../evidence/cp7-cost-before-reset.txt)) |
| CP7 (3 lần `make test` + kiểm tra sau khi dựng lại từ máy trống) | **0,0914 USD** (agent-api 0,0897; research-agent 0,0017) |
| **Tổng** | **≈ 0,214 USD** |

Embedding chạy cục bộ (vLLM) nên chi phí 0. Một lần `make test` tốn khoảng 0,02–0,04 USD.

## 9. Lỗi thật đã gặp và cách sửa

| # | Lỗi | Nguyên nhân gốc | Sửa |
|---|---|---|---|
| 1 | Không kéo được image MinIO | MinIO ngừng phát hành trên Docker Hub/Quay | build từ source bằng `go install` theo tag release |
| 2 | Docker Desktop sập (`SIGBUS`, `I/O error`) giữa lúc chạy, 3 lần | ổ C: còn 0,1 GB: ổ ảo Docker 67,5 GB + file swap WSL đều nằm trên C: | dọn build cache/image không dùng, xóa swap WSL cũ, chuyển swap sang ổ E: |
| 3 | DAG kẹt mãi ở ShortCircuit sau một lượt lỗi giữa chừng, Gold không bao giờ công bố | "có thay đổi" chỉ dựa vào sự kiện mới của lượt hiện tại | lưu version Bronze đã công bố; bronze báo `changed` khi Bronze đi trước phần đã công bố |
| 4 | `run_python` luôn lỗi, mô hình tự tính nhẩm ra số sai | bọc hàm bằng `**kw` làm LangChain suy schema thành tham số `kw` | truyền `args_schema` thật; thêm luật "không tự tính thay công cụ" vào system prompt |
| 5 | Gateway MCP 403 "The key has no MCP servers granted" | virtual key LiteLLM mặc định không có quyền MCP | `key/update` với `object_permission.mcp_servers` trong `litellm-keys.sh` |
| 6 | ClickHouse unhealthy dù đang chạy | healthcheck gọi `localhost` -> IPv6 `::1`, ClickHouse chỉ nghe IPv4 | dùng `127.0.0.1` |
| 7 | Chat 502 sau 80 s | Gemini trả 503 quá tải, LiteLLM chỉ thử lại 2 lần | `router_settings.num_retries: 5` |
| 8 | `airflow-init` thoát 127 `--lastname: command not found` | YAML `>-` giữ xuống dòng ở dòng thụt sâu hơn | thụt đều |
| 9 | vLLM không khởi động: `max_model_len 512 > 128`, `/dev/shm` quá nhỏ | mô hình khai báo 128 token; shm mặc định 64 MB | `VLLM_ALLOW_LONG_MAX_MODEL_LEN=1`, `shm_size: 1g` |
| 10 | Script verify đọc trạng thái DAG rỗng trên Windows | `jq` bản Windows in `\r\n` | `tr -d '\r'` |
| 12 | Langfuse web khởi động lại khi mở trang trace (`JavaScript heap out of memory`) | Node giới hạn heap theo bộ nhớ container 1,5 GiB | `NODE_OPTIONS=--max-old-space-size=1536`, `mem_limit: 2g` |
| 11 | `make up` xong nhưng case 3/9 sẽ rớt trên máy trống | Qdrant chỉ có tài liệu sau lịch 10 phút của DAG | `scripts/bootstrap-data.sh` kích hoạt DAG và chờ dữ liệu |

## 10. Hạn chế chưa làm / chưa kiểm chứng

- Input/output nằm ở observation `agent-chat` (SDK Langfuse 5.3 không có hàm gán I/O cấp trace), cột Input/Output của trace trong danh sách để trống.
- Không có gVisor (Windows); sandbox dùng runc cứng hóa.
- `PipelineStalled` và `AgentAvailabilityLow` chưa kích hoạt thật (cần 15 phút dừng DAG / >= 10 chat lỗi trong 1h); chỉ `ScrapeDown` được thử end-to-end.
- Chưa chạy bộ biến thể ẩn của giảng viên; mô hình `flash-lite` nhỏ nên các case 4, 5, 10 có thể dao động. Đổi `LLM_MODEL` sang Claude Haiku/GPT-4o-mini nếu có key.
- Lời gọi MCP qua gateway LiteLLM chưa được nối vào trace `agent-chat` (chỉ generation LLM được nối); trong trace có cả generation phía client (`ChatOpenAI`) lẫn phía gateway (`litellm:agent-api`) cho cùng một lần gọi.
- Chưa thử trên macOS/Linux; mới chạy trên Windows + Git Bash.
- Không có demo video; luồng demo chạy được bằng `make demo` (mục 7).
- Thử tải chỉ ở mức đồng thời 4 (giới hạn tốc độ của khóa Gemini); chưa thử chaos với Postgres/Kafka.

## 11. Đóng góp

Một thành viên (Đỗ Duy Bộ, GitHub `flying-bug`) làm toàn bộ; lịch sử git trên nhánh `main` khớp với các chặng CP1–CP7.
