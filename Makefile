# -------- Settings --------
PY := python
VENV := .venv
REQ := producer/requirements.txt
PRODUCER_DIR := producer
PRODUCER_IMAGE := gnn-logs-producer:latest
COMPOSE := docker compose
COMPOSE_FILE := docker-compose.yaml     # your producer-only compose
DATA_DIR := ./data
TOPIC ?= logs.raw
BOOTSTRAP ?= kafka:9092
SPEED ?= 5x

# Cross-platform Python executable detection
ifeq ($(OS),Windows_NT)
    PYTHON := $(VENV)/Scripts/python.exe
    PIP := $(VENV)/Scripts/pip.exe
else
    PYTHON := $(VENV)/bin/python
    PIP := $(VENV)/bin/pip
endif

# Default target
.DEFAULT_GOAL := help

# -------- Helpers --------
.PHONY: help
help: ## Show this help
	@echo "Targets:"
	@grep -E '^[a-zA-Z_-]+:.*?## ' Makefile | sed 's/:.*## /  - /'

# -------- Local (venv) workflow --------
.PHONY: venv
venv: ## Create venv and install dependencies
	$(PY) -m venv $(VENV)
	$(PYTHON) -m pip install -U pip
	$(PYTHON) -m pip install -r $(REQ)

.PHONY: run-local
run-local: ## Run producer locally (uses venv); set BOOTSTRAP=host:9092, TOPIC, SPEED
	$(PYTHON) $(PRODUCER_DIR)/replay.py \
		--bootstrap $(BOOTSTRAP) \
		--topic $(TOPIC) \
		--data-dir $(DATA_DIR) \
		--speed $(SPEED)

.PHONY: qps
qps: ## Run producer locally at fixed QPS (set QPS=500)
	$(PYTHON) $(PRODUCER_DIR)/replay.py \
		--bootstrap $(BOOTSTRAP) \
		--topic $(TOPIC) \
		--data-dir $(DATA_DIR) \
		--qps $(QPS)

.PHONY: lint
lint: ## Basic lint (ruff if installed; otherwise no-op)
	@command -v ruff >/dev/null 2>&1 && ruff $(PRODUCER_DIR) || echo "ruff not installed; skipping"

.PHONY: format
format: ## Auto-format with black (if installed)
	@command -v black >/dev/null 2>&1 && black $(PRODUCER_DIR) || echo "black not installed; skipping"

# -------- Docker workflow --------
.PHONY: build
build: ## Build producer image
	$(COMPOSE) -f $(COMPOSE_FILE) build producer

.PHONY: up
up: ## Start producer-only compose (ensure Kafka is reachable)
	$(COMPOSE) -f $(COMPOSE_FILE) up -d

.PHONY: down
down: ## Stop compose and remove containers
	$(COMPOSE) -f $(COMPOSE_FILE) down -v

.PHONY: logs
logs: ## Tail producer logs
	$(COMPOSE) -f $(COMPOSE_FILE) logs -f producer

.PHONY: run
run: build up logs ## Build, start, and tail logs

.PHONY: restart
restart: ## Restart producer container
	$(COMPOSE) -f $(COMPOSE_FILE) restart producer

# -------- Kafka Monitoring --------
.PHONY: consume
consume: ## Consume messages from Kafka topic (real-time)
	docker exec -it kafka kafka-console-consumer \
		--bootstrap-server localhost:9092 \
		--topic $(TOPIC) \
		--from-beginning

.PHONY: consume-json
consume-json: ## Consume and pretty-print JSON messages (requires local Python)
	docker exec kafka kafka-console-consumer \
		--bootstrap-server localhost:9092 \
		--topic $(TOPIC) \
		--from-beginning \
		--property print.key=true \
		--property print.timestamp=true | $(PYTHON) -m json.tool

.PHONY: topic-info
topic-info: ## Show topic information (partitions, offsets, etc.)
	docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 \
		--describe --topic $(TOPIC)

.PHONY: topic-list
topic-list: ## List all Kafka topics
	docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --list

.PHONY: topic-stats
topic-stats: ## Show message count and offsets for topic
	docker exec -it kafka kafka-run-class kafka.tools.GetOffsetShell \
		--broker-list localhost:9092 \
		--topic $(TOPIC) \
		--time -1

.PHONY: kafka-ui
kafka-ui: ## Open Kafka UI in browser (runs on http://localhost:8080)
	@echo "Kafka UI available at: http://localhost:8080"
	@echo "Starting Kafka UI..."
	$(COMPOSE) -f $(COMPOSE_FILE) up -d kafka-ui
	@echo "Waiting for UI to start..."
ifeq ($(OS),Windows_NT)
	@timeout /t 3 /nobreak >nul 2>&1 || ping 127.0.0.1 -n 3 >nul
	@powershell -Command "Start-Process 'http://localhost:8080'" 2>nul || cmd /c start http://localhost:8080 2>nul || echo "Please open http://localhost:8080 in your browser"
else
	@sleep 3
	@open http://localhost:8080 2>/dev/null || xdg-open http://localhost:8080 2>/dev/null || echo "Please open http://localhost:8080 in your browser"
endif

# -------- Utilities --------
.PHONY: data
data: ## Create ./data if missing
	mkdir -p $(DATA_DIR)

.PHONY: clean
clean: ## Remove venv and Python caches
ifeq ($(OS),Windows_NT)
	if exist $(VENV) rmdir /s /q $(VENV)
	for /d /r . %%d in (__pycache__) do @if exist "%%d" rmdir /s /q "%%d"
	if exist .pytest_cache rmdir /s /q .pytest_cache
else
	rm -rf $(VENV) **/__pycache__ .pytest_cache
endif

.PHONY: doctor
doctor: ## Quick env check
	@echo "Python: $$($(PY) --version)"
	@echo "Docker: $$(docker --version | sed 's/,.*//')"
	@echo "Compose: $$(docker compose version | sed 's/,.*//')"
	@echo "Kafka bootstrap: $(BOOTSTRAP)"
	@test -d $(DATA_DIR) || (echo "WARN: $(DATA_DIR) missing"; exit 0)
