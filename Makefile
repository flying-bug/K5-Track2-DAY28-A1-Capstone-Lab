SHELL := bash
COMPOSE := docker compose

.PHONY: env models up verify verify-cp1 verify-cp2 verify-cp3 verify-cp4 verify-cp5 verify-cp6 reseed test demo chaos stop status down-volumes

env:            ## sinh .env (secret ngẫu nhiên, không ghi đè giá trị cũ)
	@bash scripts/init-env.sh

models: env     ## tải mô hình embedding vào ./models (chỉ một lần)
	@if [ -f models/paraphrase-multilingual-MiniLM-L12-v2/config.json ]; then echo "models: đã có"; \
	 else $(COMPOSE) --profile tools run --rm model-download; fi

up: env models  ## dựng toàn bộ, idempotent, chờ sẵn sàng
	@test -f .llm.env || { echo "!! Thiếu .llm.env (LLM_API_KEY, LLM_MODEL). Xem .env.example"; exit 1; }
	$(COMPOSE) up -d --remove-orphans
	@bash scripts/wait.sh
	@bash scripts/litellm-keys.sh
	@bash scripts/bootstrap-data.sh

verify: verify-cp1 verify-cp2 verify-cp3 verify-cp4 verify-cp5 verify-cp6  ## tự kiểm từng chặng, ghi bằng chứng vào evidence/

verify-cp4:
	@mkdir -p evidence
	@bash scripts/verify-cp4.sh 2>&1 | tee evidence/cp4-gateway-mcp-a2a.txt; exit $${PIPESTATUS[0]}

verify-cp3:
	@mkdir -p evidence
	@bash scripts/verify-cp3.sh 2>&1 | tee evidence/cp3-lakehouse.txt; exit $${PIPESTATUS[0]}

verify-cp1:
	@mkdir -p evidence
	@bash scripts/verify-cp1.sh 2>&1 | tee evidence/cp1-core.txt; exit $${PIPESTATUS[0]}

verify-cp2:
	@mkdir -p evidence
	@bash scripts/verify-cp2.sh 2>&1 | tee evidence/cp2-cdc.txt; exit $${PIPESTATUS[0]}

reseed:         ## nạp lại dữ liệu với seed khác: make reseed SEED=29 (DELETE -> sự kiện xóa CDC)
	$(COMPOSE) run --rm -e DATA_SEED=$(or $(SEED),28) seed-loader python generate.py --load --reset

test:           ## bộ chấp nhận 10 case (gọi /chat thật)
	@python tests/acceptance.py

chaos:          ## thử tải (LOAD_N câu, LOAD_C đồng thời) + tắt mcp-data/qdrant/litellm, đo hồi phục
	@mkdir -p evidence
	@python tests/load_chaos.py 2>&1 | tee evidence/cp7-load-chaos.txt; exit $${PIPESTATUS[0]}

demo:           ## demo end-to-end: đổi CRM -> Gold -> hỏi -> tạo yêu cầu + duyệt -> trace (DEMO_ACC=C-xxxx tùy chọn)
	@mkdir -p evidence
	@bash scripts/demo.sh 2>&1 | tee evidence/demo.txt

verify-cp6:
	@mkdir -p evidence
	@bash scripts/verify-cp6.sh 2>&1 | tee evidence/cp6-observability.txt; exit $${PIPESTATUS[0]}

verify-cp5:
	@mkdir -p evidence
	@python tests/acceptance.py 2>&1 | tee evidence/cp5-agent.txt; exit $${PIPESTATUS[0]}

stop:
	$(COMPOSE) stop

status:
	$(COMPOSE) ps -a --format 'table {{.Service}}\t{{.State}}\t{{.Health}}\t{{.Ports}}'

down-volumes:   ## XÓA toàn bộ dữ liệu (dùng để thử "máy trống")
	$(COMPOSE) down -v --remove-orphans
