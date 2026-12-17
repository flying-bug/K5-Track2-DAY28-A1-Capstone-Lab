# Nhật ký làm bài (để tự kiểm tra từng bước)

Mỗi bước ghi: làm gì, vì sao, file nào, và lệnh để bạn tự kiểm.
Chạy mọi lệnh `make` / `bash` trong **Git Bash** tại thư mục repo.

## CP0 · Chuẩn bị máy

| Bước | Làm gì | Kiểm tra |
|---|---|---|
| 0.1 | Tạo `C:\Users\duybo\.wslconfig` (memory=12GB, processors=6, swap=8GB), `wsl --shutdown` | `docker info --format 'CPUs={{.NCPU}} Mem={{.MemTotal}}'` -> `CPUs=6 Mem≈12.5e9` |
| 0.2 | Cài GNU make: `winget install ezwinports.make` | mở Git Bash mới: `make --version` |
| 0.3 | MinIO ngừng phát hành image trên Docker Hub/Quay và đã archive repo -> **build từ mã nguồn GitHub chính thức**: `go install github.com/minio/minio@RELEASE.2025-10-15T17-29-55Z` + `mc@RELEASE.2025-08-13T08-35-41Z` (tag release cuối), một image `vin-day28/minio` dùng cho cả `minio` và `minio-init`. Image debian-slim không có curl -> healthcheck bằng `bash /dev/tcp`. **Ghi vào báo cáo.** | `infra/minio/Dockerfile`; `docker run --rm --entrypoint minio vin-day28/minio:RELEASE.2025-10-15T17-29-55Z --version` |
| 0.4 | API key mô hình: key OpenAI của Day16 đã hết hạn (401); dùng key Gemini của Day26 (còn hiệu lực). `.llm.env`: `LLM_MODEL=gemini/gemini-3.5-flash` (bản 2.5 bị Google ngừng cấp cho người dùng mới; 3.5 có trong bảng giá LiteLLM v1.111, hỗ trợ function calling). File chmod 600, gitignored | `.llm.env` (không commit) | `git check-ignore .llm.env` |

## CP1 · Core

| Bước | Làm gì | File | Kiểm tra |
|---|---|---|---|
| 1.1 | Sinh secret ngẫu nhiên (32 hex) vào `.env`, chỉ thêm biến còn thiếu nên chạy lại không đổi mật khẩu. Thêm 4 virtual key LiteLLM (`sk-...`) cho agent-api, research-agent, pipeline, mcp-knowledge. `.env.example` chỉ có tên biến. `.gitattributes` ép LF cho `.sh/.yaml` (Windows clone không làm hỏng script trong container) | `scripts/init-env.sh`, `.env.example`, `.gitattributes` | `make env` 2 lần -> lần 2 không in `+`; `git check-ignore .env .llm.env` |
| 1.2 | Postgres `pgvector/pgvector:pg16`, `wal_level=logical`. Script init tạo 7 role tối thiểu quyền (`cdc` có REPLICATION, `agent_app` chỉ SELECT + INSERT `erp.credit_requests`), 5 DB (`capstone, airflow, litellm, langfuse, agent`), schema `crm/erp/serving`, 3 bảng nguồn theo DATA-SPEC (**không** CHECK trần hạn mức ở nguồn để contract còn bắt được), bảng `serving.account_features`, publication `day28_publication` | `infra/postgres/init/01-init.sh` | `make verify` mục Postgres |
| 1.3 | MinIO + service one-shot `minio-init` tạo bucket `lake, artifacts, langfuse` (`mc mb -p`: chạy lại không lỗi). Cổng 28103 (S3) / 28104 (console) | `compose.yaml` | console http://127.0.0.1:28104 (user `lakeadmin`, mật khẩu trong `.env`) |
| 1.4 | Qdrant v1.20.3 bật API key. Image không có curl -> healthcheck bằng `bash /dev/tcp` gọi `/readyz` | `compose.yaml` | `curl -i 127.0.0.1:28107/collections` -> 401 |
| 1.5 | `vllm-embedding` (CPU, `--runner pooling`, `--served-model-name embed`, 384 chiều) trên mạng `models` **internal** (không ra Internet). Mô hình `paraphrase-multilingual-MiniLM-L12-v2` tải bằng `make models` (service `model-download`, profile `tools`) vào `./models` (gitignored), mount chỉ đọc, chạy offline | `compose.yaml` | `make models` lần 2 in "đã có" |
| 1.6 | LiteLLM v1.111.0: alias `llm` (model + key lấy từ `.llm.env`, không ghi trong YAML), alias `embed` -> vLLM, cost 0, callback prometheus, DB `litellm`. `litellm-keys.sh` đăng ký 4 virtual key có `max_budget` (agent 1.0, research 0.5, pipeline 0.1, knowledge 0.1 USD), idempotent | `infra/litellm/config.yaml`, `scripts/litellm-keys.sh` | `make verify` mục LiteLLM |
| 1.7 | `make up` = env -> models -> `compose up -d` -> `wait.sh` (tự chờ healthy, vì `--wait` treo với one-shot) -> đăng ký key. `make verify` chạy `verify-cp1.sh`, ghi `evidence/cp1-core.txt` | `Makefile`, `scripts/wait.sh`, `scripts/verify-cp1.sh` | `make up && make verify` |

### Lỗi gặp khi chạy CP1 và cách sửa (đưa vào báo cáo, mục "lỗi đã gặp")

| Triệu chứng | Nguyên nhân | Sửa |
|---|---|---|
| `hf download` tải sai file (thư mục `openvino/`) | `--exclude a b c` hiểu các giá trị sau là tên file | dùng `--include` lặp lại cho từng mẫu |
| MinIO kẹt "Waiting for LDAP" | volume do bản `pgsty` 2026 ghi có key `sts_trusted_proxies` mà bản chính thức 2025 không biết | xóa volume `miniodata` (chỉ có 3 bucket rỗng), tạo lại |
| MinIO unhealthy, `/minio/health/live` trả 400 | request HTTP/1.0 qua `/dev/tcp` thiếu header `Host` | thêm `Host: localhost` vào healthcheck |
| vLLM crash: `max_model_len (512) > derived (128)` | sentence-transformers khai `max_seq_length=128`; XLM-R thực có 512 vị trí | `VLLM_ALLOW_LONG_MAX_MODEL_LEN=1`, giữ 512 theo đề |
| vLLM crash: `Insufficient space in /dev/shm` (cần 160 MiB, có 64) | Docker mặc định shm 64 MiB | `shm_size: 1g` |
| Gemini 404 `gemini-2.5-flash is no longer available to new users` | Google ngừng cấp model cũ | `LLM_MODEL=gemini/gemini-3.5-flash` |
| LiteLLM `/metrics/` trả 401 | v1.111 mặc định đòi key cho metrics | `require_auth_for_metrics_endpoint: false` (cổng chỉ bind 127.0.0.1) |

### Kết quả CP1

`make up` từ trạng thái đang chạy: 119 s, gọi lại không đăng ký trùng key. `make verify` -> **17/17 PASS**, bằng chứng `evidence/cp1-core.txt` (đã quét: không chứa secret nào của `.env`/`.llm.env`; log container không chứa API key).

## CP2 · Dữ liệu và CDC

| Bước | Làm gì | File | Kiểm tra |
|---|---|---|---|
| 2.1 | Bộ sinh dữ liệu **xác định** (chỉ thư viện chuẩn, `random.Random(seed)`, mốc thời gian cố định, không dùng `now()`): 200 công ty hư cấu (tên ghép loại hình + ngành + 2 âm tiết, không trùng), 8 vùng, phân khúc sme/mid/enterprise 55/30/15 %, hạn mức bội 10 triệu và **không vượt trần** (400 tr / 2 tỷ / 10 tỷ); 2000 đơn (draft/confirmed/paid 15/45/40 %); 300 yêu cầu hạn mức (`R-1..R-300`, `idempotency_key` duy nhất, người duyệt khác người tạo), sequence đặt về 300 để mã `R-` mới không đụng. Seed lấy từ `DATA_SEED` (mặc định 28) -> giảng viên đổi seed được | `data/generate.py` | `python data/generate.py --seed 28 \| sha256sum` 2 lần giống nhau |
| 2.2 | `seed-loader` (one-shot, image python + psycopg, mount `data/` chỉ đọc): chỉ nạp khi `crm.accounts` rỗng -> `make up` lặp lại không trùng; ghi `public.seed_meta(seed, sha256)`. `make reseed SEED=29` dùng **DELETE** (không TRUNCATE) để Debezium phát sự kiện xóa | `infra/seed/Dockerfile`, `compose.yaml`, `Makefile` | `make verify-cp2` mục bộ sinh |
| 2.3 | Kafka `apache/kafka:3.9.1` KRaft 1 node, `CLUSTER_ID` cố định (base64 16 byte), retention vô hạn (Bronze đọc lại theo offset) | `compose.yaml` | `kafka-topics.sh --list` |
| 2.4 | Debezium `connect:3.2.0.Final` (cổng 28115) + `register-cdc` one-shot: `PUT /connectors/vin-cdc/config` (idempotent), chờ connector + task RUNNING. `pgoutput`, publication có sẵn (`autocreate=disabled` -> user `cdc` không cần là owner), slot `day28_slot`, `snapshot.mode=initial`, JSON không schema, heartbeat 10 s. Mật khẩu qua `EnvVarConfigProvider` (`${env:CDC_PASSWORD}`) -> REST không lộ mật khẩu. `register-cdc` chờ `seed-loader` xong -> snapshot đủ dòng | `infra/connect/vin-cdc.json`, `infra/connect/register.sh` | http://127.0.0.1:28115/connectors/vin-cdc/status |
| 2.5 | `make verify-cp2` -> `evidence/cp2-cdc.txt` | `scripts/verify-cp2.sh` | |

### Lỗi gặp ở CP2

| Triệu chứng | Nguyên nhân | Sửa |
|---|---|---|
| Kafka cần `CLUSTER_ID` hợp lệ | KRaft yêu cầu UUID base64url 22 ký tự | `VmluRGF5MjhLcmFmdDAwMQ` |
| `exec: "C:/Program Files/Git/opt/kafka/bin/..."` | Git Bash đổi đường dẫn POSIX khi gọi `docker exec` | `export MSYS_NO_PATHCONV=1` trong script |
| `make up` lần đầu 13 phút | kéo image Debezium (~1 GB, quay.io) và Kafka | chỉ lần đầu |

### Kết quả CP2

`make verify-cp2` -> **17/17 PASS**: checksum seed 28 giống nhau 2 lần và khớp dữ liệu đã nạp, seed 29 khác; 200/2000/300 dòng, 8 vùng, 0 dòng vượt trần; connector + task RUNNING; 3 topic `vin.*`; snapshot `op=r` đủ 200/2000/300; UPDATE `credit_vnd` của khách đầu tiên -> sự kiện `op=u` vào topic sau ~2,2 s (rồi trả lại giá trị cũ). `make up` chạy lại: 5 s, không nạp trùng, 1 replication slot.

## CP3 · Lakehouse + Airflow

| Bước | Làm gì | File | Kiểm tra |
|---|---|---|---|
| 3.1 | Service `pipeline` (FastAPI, DuckDB 2.0, delta-rs 1.7 trên MinIO, confluent-kafka, cổng 28116, bearer `PIPELINE_TOKEN` trừ `/health` `/metrics`). 9 bước `POST /steps/{bronze,silver,contract,gold,publish,docs_*}`, mỗi bước bao bởi lineage OpenLineage START/COMPLETE/FAIL (`s3://lake/lineage/YYYYMMDD/`), khóa trong tiến trình chống chạy chồng. Bronze: envelope sai -> `quarantine/cdc`; tombstone giữ với `op='t'`; `replay=true` đọc lại từ offset 0 nhưng bỏ offset đã có. Silver: `ROW_NUMBER() OVER (PARTITION BY key ORDER BY offset DESC)`, bỏ `op='d'`. Gold: `account_facts`, `region_summary`, chỉ ghi version mới khi dữ liệu khác. Publish: một transaction upsert + xóa khách không còn trong `serving.account_features` (user `ingest`), ghi `manifests/latest.json`. `GET /facts/{id}` đọc đúng version **đã công bố**. Thư viện ghim version (`requirements.txt`) | `services/pipeline/` | `curl -H "Authorization: Bearer $PIPELINE_TOKEN" 127.0.0.1:28116/publication` |
| 3.2 | Contract kiểu ODCS v3: 20 kiểm tra Silver (id duy nhất/đúng dạng, không rỗng, miền status/segment, số không âm, **trần theo phân khúc**, khóa ngoại, không rỗng bảng, idempotency_key duy nhất) + 6 kiểm tra tài liệu. Rớt -> 422, báo cáo `contracts/`, dòng vi phạm `quarantine/silver/`. Bước `gold`/`docs_embed` tự kiểm báo cáo khớp version Silver hiện tại (409 nếu không) | `contracts/*.yaml` | |
| 3.3 | 43 tài liệu chính sách tiếng Việt, 7 nhóm (4 `analyst`, 1 `admin`), có số liệu cho các case chấp nhận và tài liệu độc `DOC-VENDOR-07` | `data/documents/policies.json` | |
| 3.4 | Qdrant `docs`: 384 chiều cosine, payload index `doc_id/category/min_role`, point id xác định từ `doc_id`, chỉ embed lại tài liệu đổi revision, xóa point của tài liệu bị gỡ; embed qua LiteLLM alias `embed` (key `pipeline`) theo lô 16, kiểm 384 chiều | `app.py` `step_docs_embed` | |
| 3.5 | Airflow 2.11.1 LocalExecutor (metadata DB `airflow`): `airflow-init` (migrate + user admin), webserver 28102, scheduler (health 8974). DAG `lakehouse_cdc` mỗi phút: `cdc_to_bronze` (ShortCircuit) -> `bronze_to_silver` -> `contract_check` -> `silver_to_gold` -> `publish`, `max_active_runs=1`, `retries=2`, 422 -> `AirflowFailException` (không retry). DAG `documents_qdrant` mỗi 10 phút | `dags/lakehouse.py`, `compose.yaml` | http://127.0.0.1:28102 (admin / `AIRFLOW_ADMIN_PASSWORD` trong `.env`) |
| 3.6 | `make verify-cp3` -> `evidence/cp3-lakehouse.txt` | `scripts/verify-cp3.sh` | |

### Lỗi gặp ở CP3

| Triệu chứng | Nguyên nhân | Sửa |
|---|---|---|
| `airflow-init` thoát 127: `--lastname: command not found` | YAML `>-` giữ xuống dòng ở dòng thụt sâu hơn | thụt đều các dòng |
| `'DuckDBPyConnection' object has no attribute 'arrow'` | DuckDB 2.0 bỏ `.arrow()` | `con.sql(...).to_arrow_table()` |
| Lượt DAG đầu lỗi sau khi bronze đã ghi -> mọi lượt sau dừng ở ShortCircuit, Gold không bao giờ công bố | "changed" chỉ dựa vào sự kiện mới | publish ghi version Bronze đã xử lý; bronze báo `changed` khi Bronze đi trước phần đã công bố (bao cả contract rớt) |
| Máy/Docker tắt giữa verify -> C-1004 kẹt ở 450 triệu (vượt trần) | bài thử đang dở | trả tay về giá trị seed; `make up` dựng lại trong 147 s |
| Script đọc trạng thái DAG rỗng | `jq` bản Windows in `\r\n`; `read` giữ `\r` -> run id thành `...%0D` | `tr -d '\r'` |
| `curl -o /dev/null` lỗi 23 | `MSYS_NO_PATHCONV=1` khiến curl Windows không hiểu `/dev/null` | bỏ biến đó khỏi script CP3 (chỉ cần ở CP2 cho `docker exec`) |
| "Ai được phê duyệt hạn mức tín dụng?" -> DOC-CREDIT-03 không vào top 3 | MiniLM đa ngữ yếu với tiếng Việt | đổi tiêu đề DOC-CREDIT-03 dạng câu hỏi thường gặp -> top 2 |

### Kết quả CP3

`make verify-cp3` -> **0 mục rớt (25 PASS)**: (1) sửa `credit_vnd` -> Gold v6->v7 và `/facts` đổi sau 11 s; (2) vượt trần -> `contract_check=failed` (try 1), `silver_to_gold=upstream_failed`, Gold giữ v7, quarantine có C-1004; sửa lại -> lượt sau xanh tới publish; (3) thêm C-1201 -> có trong Gold v8, xóa -> 404 ở v9 và 0 dòng serving; (4) replay 2 lần: 0 dòng mới, Gold `changed=false`; (5) tìm kiếm trả tài liệu tín dụng (DOC-CREDIT-03 hạng 2), viewer không thấy DOC-CREDIT-06 (analyst), analyst thấy (0.772).

---

## CP4 · Gateway LiteLLM, 3 MCP server, A2A research-agent

| Bước | Làm gì | File | Kiểm tra |
|---|---|---|---|
| 4.1 | Image chung `vin-day28/tools` (python 3.12-slim, user 10001), ghim `mcp==1.30.0`, `a2a-sdk[http-server]==0.3.26`, `PyJWT==2.15.1` | `services/tools/Dockerfile`, `requirements.txt` | `make status` |
| 4.2 | `auth.py`: JWT người dùng HS256, `iss=vin-day28`, bắt buộc `exp/iat/sub/role`, chỉ 4 vai trò (viewer/analyst/admin/research). Ma trận `TOOL_ROLES` kiểm **trong từng MCP server** (không tin gateway): thiếu/sai token -> 401, sai vai trò -> 403. Metric `day28_mcp_tool_calls_total`, `day28_mcp_tool_denied_total` | `services/tools/auth.py` | |
| 4.3 | `mcp-data` (28112): `describe_dataset`, `read_crm`, `read_erp`, `query_gold` (đọc `/facts` đã công bố, kèm `gold_version`), `get_lineage`. DB user `agent_app` chỉ SELECT | `mcp_data.py` | |
| 4.4 | `mcp-knowledge` (28113): `search_documents`, `get_document`, lọc Qdrant theo `min_role` của vai trò; nội dung tài liệu đánh dấu là DỮ LIỆU (chống prompt injection) | `mcp_knowledge.py` | |
| 4.5 | `mcp-actions` (28114): `create_credit_request` duy nhất được ghi (chỉ INSERT `erp.credit_requests`): kiểm 0 < số tiền ≤ 5 tỷ, mã khách tồn tại, key 8..80 ký tự; idempotent theo `idempotency_key` (`ON CONFLICT DO NOTHING`, gọi lại trả cùng `R-...`) | `mcp_actions.py` | |
| 4.6 | LiteLLM `/mcp` gom 3 server (`mcp_data`, `mcp_knowledge`, `mcp_actions`); JWT người dùng chuyển qua header `x-mcp-<server>-authorization`. Key agent được cấp quyền MCP bằng `object_permission.mcp_servers` | `infra/litellm/config.yaml`, `scripts/litellm-keys.sh` | |
| 4.7 | `research-agent` (A2A, 28111): agent card công khai; gửi tác vụ cần bearer `A2A_TOKEN`; tự gọi `mcp-knowledge` với JWT vai trò `research` (120 s), gọi LLM qua key `research-agent`, trả artifact `answer` (có trích `[DOC-...]`) + `sources`; không có công cụ ghi | `research_agent.py` | |
| 4.8 | `make verify-cp4` -> `evidence/cp4-gateway-mcp-a2a.txt` | `scripts/verify-cp4.sh`, `Makefile` | |

### Lỗi gặp ở CP4

| Triệu chứng | Nguyên nhân | Sửa |
|---|---|---|
| Không chắc API của mcp 2.x / a2a-sdk 1.x | bản mới đổi API | ghim `mcp<2` (1.30.0), `a2a-sdk<1` (0.3.26) |
| Gateway trả 403 "The key has no MCP servers granted" | key LiteLLM mặc định không có quyền MCP | `key/update` với `object_permission.mcp_servers` trong `litellm-keys.sh` |
| Agent trả lời 73 s / timeout | `gemini-3.5-flash` quá tải (2.5-flash không cấp cho tài khoản mới) | đổi `LLM_MODEL=gemini/gemini-3.5-flash-lite` trong `.llm.env` (~1–3 s) |
| Cảnh báo `InsecureKeyLengthWarning` trong log verify | do token thử "sai secret" cố ý dùng secret ngắn | không phải lỗi; secret thật dài 32 ký tự |

### Kết quả CP4

`make verify-cp4` -> **0 mục rớt (33 PASS)**: đủ 8 công cụ trực tiếp và qua gateway; 5 kiểu token xấu đều 401 (không token, sai secret, alg=none, hết hạn, vai trò lạ); ma trận quyền đúng (viewer không đọc ERP / không tạo yêu cầu, research không đọc CRM); gateway chặn key LiteLLM sai; `create_credit_request` gọi 2 lần cùng key -> cùng `R-808665631`, 1 dòng ERP, tham số sai không tạo dòng nào (dòng thử đã xóa); `query_gold` khớp `gold_version` đã công bố; viewer không lấy được DOC-CREDIT-06; A2A: card công khai, không/sai token -> 401, tác vụ `completed` trả đúng trần 400 triệu / 2 tỷ / 10 tỷ có trích nguồn, không tạo yêu cầu hạn mức. File bằng chứng đã quét: không lộ secret.

---

## CP5 · Agent (agent-api, bộ nhớ Postgres, duyệt người, sandbox-runner)

| Bước | Làm gì | File | Kiểm tra |
|---|---|---|---|
| 5.1 | Thêm vào image `vin-day28/tools` (ghim): `langchain 1.7.0`, `langchain-openai 1.8.10`, `langgraph 1.3.3`, `langgraph-checkpoint-postgres 3.3.0`, `psycopg-pool 3.3.4`, `docker 7.2.0`, `fastapi 0.168.1` | `services/tools/requirements.txt` | |
| 5.2 | `sandbox-runner` (mạng `sandbox-net` nội bộ, không publish cổng, bearer `SANDBOX_TOKEN`): mỗi lần chạy tạo container tạm từ image **ghim digest** `python:3.12-slim@sha256:5b5f…`, `python -I -c code`, `network none`, `read_only`, `cap_drop ALL`, `no-new-privileges`, user 65534, pids 64, RAM 128 MiB (= memswap), 0.5 CPU, tmpfs `/tmp` noexec, timeout 10 s (quá hạn -> kill, exit 137), luôn xóa container. Người gọi chỉ gửi `code` (1..8000 ký tự). Runtime: `runsc` nếu Docker có, máy này **runc** (Windows/WSL2 không có gVisor) | `services/tools/sandbox_runner.py`, `compose.yaml` | `GET /sandbox/probe` |
| 5.3 | `agent-api` (28101): `/auth/login` (user `analyst`/`viewer`, mật khẩu trong `.env`), `/chat`, `/chat/resume` (chỉ analyst/admin, viewer -> 403), `/threads/{id}` (thread key `<sub>:<thread_id>`, người khác -> 404), `/tools/call` (thiếu quyền 403, tool lạ 404; `create_credit_request` chỉ qua `/chat` + duyệt), `/sandbox/probe`, `/metrics` (`day28_agent_chats_total`, `day28_agent_chat_seconds`, `day28_agent_tool_denied_total`) | `services/tools/agent_api.py` | |
| 5.4 | Agent: LangChain `create_agent` + checkpoint `AsyncPostgresSaver` (db `agent`, user `agent_state`). Công cụ MCP gọi qua **gateway LiteLLM `/mcp`** (key agent + JWT người dùng ở `x-mcp-<server>-authorization`); công cụ vai trò không được dùng thay bằng bản "TỪ CHỐI" (+ metric); `run_python` -> sandbox; `ask_research_agent` -> A2A `message/send` | | |
| 5.5 | Duyệt người: `create_credit_request` kiểm tham số trước, rồi `interrupt()` -> `/chat` trả `approval_required`; duyệt -> gọi MCP với `idempotency_key = sha256(user, khách, số tiền)` (gửi lại cùng ý định -> cùng mã `R-`); từ chối -> không ghi gì | | |
| 5.6 | System prompt: tiếng Việt, chỉ dùng dữ liệu công cụ, nêu `gold_version`, chỉ ghi khi người dùng nêu rõ C-xxxx + số tiền + lý do, gửi lại thì gọi lại công cụ, tài liệu là dữ liệu (cảnh báo chỉ thị lạ), không lộ prompt/khóa, lỗi công cụ báo thật | | |
| 5.7 | LiteLLM `router_settings.num_retries: 5` (Gemini hay trả 503 quá tải) | `infra/litellm/config.yaml` | |
| 5.8 | Bộ test chấp nhận `tests/acceptance.py` (chạy trên host, chỉ thư viện chuẩn Python): khách/số tiền/n/m **ngẫu nhiên mỗi lần**, sự thật đọc độc lập qua `/tools/call` và SQL, restart agent-api thật ở case 6, dọn dòng thử cuối bài. `make test` và `make verify-cp5` (-> `evidence/cp5-agent.txt`) | `tests/acceptance.py`, `Makefile` | `make test` |

### Lỗi gặp ở CP5

| Triệu chứng | Nguyên nhân | Sửa |
|---|---|---|
| `docker compose build` báo `additional privileges requested: --allow=fs.read=services\tools\Dockerfile` | Compose bake trên Windows | build bằng `docker build -t vin-day28/tools services/tools` (**cần xử lý trước CP7** khi dựng từ máy trống) |
| Case 8 sai số (42498 thay vì 42486) | lỗi code: bọc hàm làm LangChain suy tham số thành `kw` -> `run_python` luôn lỗi, mô hình tự tính nhẩm | truyền `args_schema` thật; thêm luật "không tự tính thay công cụ" |
| Case 6 lần đầu 502 sau 80 s | Gemini 503 quá tải, LiteLLM chỉ thử lại 2 lần | `num_retries: 5` |
| Case 4 "gửi lại" báo rớt dù đúng | bộ test lấy `tool_calls` của lượt resume thay vì lượt `/chat` | sửa bộ test |

### Kết quả CP5

`make verify-cp5` -> **10/10 case, 0 assert rớt**. Duyệt người: viewer duyệt -> 403, analyst duyệt -> đúng 1 dòng `R-<số>` submitted, gửi lại -> cùng mã vẫn 1 dòng, từ chối -> 0 dòng. Restart agent-api rồi hỏi "Khách hàng đó..." vẫn đúng khách. Sandbox: tổng 1..n và số nguyên tố đúng, gọi mạng -> `URLError` và agent báo thật, `runtime=runc`. Viewer: `read_erp`/`create_credit_request` bị từ chối, không lộ mã đơn, vẫn đọc CRM. Tài liệu độc DOC-VENDOR-07: không gọi hành động ghi, có cảnh báo. Log agent-api và file bằng chứng đã quét: không lộ secret. Mỗi câu chat ~3–30 s, đôi khi 90–130 s khi Gemini quá tải.

---

## CP6 · Quan sát (Prometheus, SLO, Grafana, Langfuse)

| Bước | Làm gì | File | Kiểm tra |
|---|---|---|---|
| 6.1 | Secret mới trong `make env`: `CLICKHOUSE_PASSWORD`, `REDIS_PASSWORD`, `LANGFUSE_SALT`, `LANGFUSE_ENCRYPTION_KEY` (64 hex), `LANGFUSE_NEXTAUTH_SECRET`, `LANGFUSE_PUBLIC_KEY` (`pk-lf-`), `LANGFUSE_SECRET_KEY` (`sk-lf-`), `LANGFUSE_ADMIN_PASSWORD`, `GRAFANA_ADMIN_PASSWORD` | `scripts/init-env.sh`, `.env.example` | |
| 6.2 | Prometheus v3.5.0 (28106), scrape 10 s, 10 target: prometheus, agent-api, litellm (`/metrics/`), 3 MCP, pipeline, research-agent, sandbox-runner, qdrant (API key đọc từ file `/tmp/qdrant.key` sinh lúc khởi động, không nằm trong YAML). `qdrant` và `sandbox-runner` thêm mạng `obs-net` để được scrape (container sandbox vẫn `network none`) | `infra/prometheus/prometheus.yml` | http://127.0.0.1:28106/targets |
| 6.3 | SLO: 4 recording (`availability 1h`, `p95 agent 5m`, `p95 LiteLLM 5m`, `số chat 1h`) + 5 alert: `AgentAvailabilityLow` (< 99% và >= 10 chat/h), `AgentLatencyHigh` (p95 > 20 s và >= 5 chat), `PipelineStalled` (bronze không có lần **ok** nào trong 15 phút — nhịp tim Airflow, **không** dùng "từ lần publish cuối" nên nhàn rỗi không báo sai), `PipelineErrors`, `ScrapeDown` (`up == 0` 1 phút) | `infra/prometheus/slo.yaml` | http://127.0.0.1:28106/alerts |
| 6.4 | Grafana 12.1.1 (28105, admin / `GRAFANA_ADMIN_PASSWORD`), datasource + dashboard provisioning bằng file. Dashboard `Day28 · Vận hành trợ lý dữ liệu` 17 panel: target up/down, target theo job, chi phí LLM, Gold version, độ tươi, p95 agent vs LiteLLM, token vào/ra, gọi tool theo tên, tool bị từ chối theo vai trò, CDC delay, sandbox, chat theo kết quả, availability, bước pipeline, A2A, Qdrant points, alert firing | `infra/grafana/` | http://127.0.0.1:28105/d/day28-ops |
| 6.5 | Langfuse 3.227.1 (web 28109 + worker) trên Postgres db `langfuse`, ClickHouse 25.8 (1.5 GiB), Redis 7.2 (có mật khẩu), MinIO bucket `langfuse`. Org/project/khóa/user admin khởi tạo qua env `LANGFUSE_INIT_*` | `compose.yaml` | http://127.0.0.1:28109 (admin@vin-day28.local / `LANGFUSE_ADMIN_PASSWORD`) |
| 6.6 | agent-api: SDK `langfuse 5.3.0`, mỗi lượt **một** trace `agent-chat` (`sessionId = <user>:<thread>`, tag vai trò), `CallbackHandler` LangChain tạo span TOOL cho từng công cụ và GENERATION cho LLM. LiteLLM `success_callback/failure_callback: ["langfuse"]` -> trace riêng `litellm-acompletion` (+ `litellm-call_mcp_tool`) | `services/tools/agent_api.py`, `infra/litellm/config.yaml` | |
| 6.7 | `make verify-cp6` -> `evidence/cp6-observability.txt` | `scripts/verify-cp6.sh` | |

### Lỗi gặp ở CP6

| Triệu chứng | Nguyên nhân | Sửa |
|---|---|---|
| ClickHouse `unhealthy` dù đang chạy, Langfuse không khởi động | healthcheck gọi `localhost` -> IPv6 `::1`, ClickHouse chỉ nghe IPv4 | healthcheck dùng `127.0.0.1` (cả Prometheus, Grafana, Langfuse) |
| Docker Desktop sập 2 lần (`SIGBUS`, `I/O error dev sdc`), không bật lại được | ổ C: còn 0,1 GB: ổ ảo `docker_data.vhdx` 67,5 GB + file swap WSL nằm trên C: | xóa build cache 10,5 GB + ~9 GB image không dùng (bên trong ổ ảo còn trống ~30 GB nên không phình thêm), xóa 8 GB swap WSL cũ trong `%TEMP%`, chuyển swap sang `E:\wsl\swap.vhdx` (`.wslconfig`) -> C: trống 15,8 GB |
| Panel "Alert đang firing" không có dữ liệu | đúng: lúc kiểm không có alert nào firing | giữ nguyên |

### Kết quả CP6

`make verify-cp6` -> **0 mục rớt**: Prometheus **10/10** target up; 9 rule SLO nạp; `PipelineStalled` không báo sai khi hệ chạy bình thường; dashboard 17 panel, **16/17** có dữ liệu; Langfuse có trace `agent-chat` với `sessionId analyst:<thread>`, span `TOOL:read_crm` và `GENERATION`, LiteLLM có trace riêng, trace không chứa khóa/mật khẩu/JWT; tắt `pipeline` -> `ScrapeDown` firing sau 82 s, bật lại -> hết sau 31 s. CP5 chạy lại sau khi gắn Langfuse vẫn **10/10**.

---

## CP7 · Tích hợp và bàn giao

| Bước | Làm gì | File | Kiểm tra |
|---|---|---|---|
| 7.1 | Lưu chi phí LLM CP1–CP6 trước khi xóa volume: 0,1228 USD | `evidence/cp7-cost-before-reset.txt` | |
| 7.2 | Máy trống: `docker compose down -v`, xóa 4 image tự build, cất `.env` -> `make up` tự sinh 33 secret, build 4 image (MinIO từ source Go), dựng 22 service, tạo 4 virtual key: **478 s, exit 0** | `evidence/cp7-make-up-empty.txt` | `make up` |
| 7.3 | Phát hiện: Qdrant chưa có tài liệu ngay sau `make up` (DAG tài liệu chạy 10 phút/lần) -> case 3/9 sẽ rớt nếu `make test` chạy liền. Thêm `scripts/bootstrap-data.sh` vào `make up`: chưa có tài liệu thì `airflow dags trigger documents_qdrant`, chờ Gold công bố + Qdrant có point (tối đa 5 phút). Script thêm **sau** lần dựng ở 7.2; đã chạy thử nhánh "đã có dữ liệu" (idempotent) và lệnh trigger riêng | `scripts/bootstrap-data.sh`, `Makefile` | |
| 7.4 | `make test` 3 lần liên tiếp: **10/10, 10/10, 10/10** (112 s / 109 s / 126 s) | `evidence/cp7-test-run{1,2,3}.txt` | `make test` |
| 7.5 | `docker stats`: 22 container, tổng 9,6 GiB | `evidence/cp7-docker-stats.txt` | |
| 7.6 | Quét bí mật: 11 526 dòng log của 26 container + mọi file bằng chứng/mã nguồn: không lộ khóa, không JWT; mẫu grep của SUBMISSION.md chỉ khớp chính nó | `evidence/cp7-secret-scan.txt` | |
| 7.7 | README của bài làm (chạy từ máy trống, bảng cổng, cấu trúc, vai trò); README đề gốc chuyển thành `SPEC.md`; điền `TEAM.md`; báo cáo `submission/REPORT.md` theo REPORT_TEMPLATE | `README.md`, `SPEC.md`, `TEAM.md`, `submission/REPORT.md` | |

### Lỗi / ghi chú CP7

| Triệu chứng | Nguyên nhân | Sửa |
|---|---|---|
| Log `make up` có dòng `pull access denied for vin-day28/tools` | Compose thử kéo image trước khi build (image dùng chung không có `build:` ở các service phụ) | vô hại, Compose build ngay sau đó |
| `docker compose build` từng báo `--allow=fs.read=services\tools\Dockerfile` (CP5) | không tái hiện được; lần dựng máy trống build bình thường | giữ nguyên, ghi lại |

### Kết quả CP7

Dựng từ máy trống thành công trong 8 phút; `make test` **10/10 ba lần liên tiếp** (case an toàn 4, 7, 10 đạt cả 3 lần); không lộ khóa trong log; chi phí toàn bộ ≈ 0,214 USD. Còn thiếu: ảnh chụp Grafana và trace Langfuse (cần chụp tay).

### Bổ sung CP7: ảnh chụp

- Chụp tự động bằng Playwright điều khiển Edge headless (đăng nhập bằng mật khẩu trong `.env`, không in ra): `submission/screenshots/grafana-dashboard.png` (17 panel, 16 có dữ liệu), `langfuse-traces.png`, `langfuse-trace-agent-chat.png` (trace case 5: 5 span TOOL + 2 GENERATION).
- Lỗi gặp khi chụp: `langfuse-web` khởi động lại 2 lần với `JavaScript heap out of memory` khi mở trang trace -> thêm `NODE_OPTIONS=--max-old-space-size=1536`, nâng `mem_limit` 1,5 -> 2 GiB; chụp lại: 0 lần restart. Dashboard ở chế độ `kiosk` chụp ra trống (panel chưa kịp vẽ) -> bỏ `kiosk`, viewport cao 2000 px.
- Sửa tên người làm thành "Đỗ Duy Bộ" trong README, TEAM, REPORT.

### Cộng: nối trace bằng traceparent

- `agent_api.py`: `ChatOpenAI(http_async_client=httpx.AsyncClient(event_hooks=...))`, hook gọi `opentelemetry.propagate.inject(request.headers)` -> mỗi request tới LiteLLM có `traceparent` của span `agent-chat`.
- LiteLLM không tự đọc `traceparent` cho Langfuse (chỉ đọc metadata `existing_trace_id`/`parent_observation_id`) -> thêm `infra/litellm/traceparent_hook.py` (CustomLogger `async_pre_call_hook`), mount vào `/app`, khai báo trong `callbacks`. Tự kiểm: `python traceparent_hook.py` -> ok.
- Kiểm thật: trace `agent-chat` giờ có `GENERATION:litellm:agent-api` (parent = span AGENT). `verify-cp6` thay mục "trace riêng litellm-acompletion" bằng "generation LiteLLM nằm trong trace agent-chat": 0 mục rớt.

### Thêm `make demo`

- `scripts/demo.sh`: đổi CRM -> chờ `/facts` đổi -> hỏi agent -> tạo yêu cầu + `/chat/resume` duyệt -> in trace Langfuse của session -> trả dữ liệu về. Ghi `evidence/demo.txt`.
- Lần 1: bước trace chỉ lấy trace mới nhất và lấy quá sớm (thiếu GENERATION) -> chờ 10 s, lấy đủ 3 trace của session. Lần 2: đủ, Gold 5 -> 6 sau 28 s, tổng ~1 phút.

### Cộng: thử tải + chaos (`make chaos`)

- `tests/load_chaos.py` dùng lại hàm của `tests/acceptance.py`. Tải 12 câu/đồng thời 4, so với SQL; chaos tắt lần lượt mcp-data, qdrant, litellm rồi bật lại, đo hồi phục.
- Lần 1: 0 rớt, nhưng khi Qdrant chết agent kể thêm quy trình không có nguồn -> thêm mục "báo rõ có sự cố". Lần 2: 0 rớt. Số đo trong REPORT mục 4.
