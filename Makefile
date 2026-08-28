.PHONY: python-install python-env python-run python-test python-deps python-deps-down python-docker-run python-rag-run python-e2e

PYTHON_APP := smart-campus-life-python
VENV_BIN := .venv/bin

python-install:
	$(VENV_BIN)/pip install -e "./$(PYTHON_APP)[dev]"

python-env:
	test -f "$(PYTHON_APP)/.env" || cp "$(PYTHON_APP)/.env.example" "$(PYTHON_APP)/.env"
	@echo "配置文件：$(PYTHON_APP)/.env"

python-run:
	cd "$(PYTHON_APP)" && ../$(VENV_BIN)/uvicorn app.main:app --reload --port $${PORT:-8082}

python-test:
	$(VENV_BIN)/pytest -q "$(PYTHON_APP)/tests"

python-deps:
	docker compose --env-file .env -f "$(PYTHON_APP)/docker-compose.dev.yml" up -d

python-deps-down:
	docker compose --env-file .env -f "$(PYTHON_APP)/docker-compose.dev.yml" down

python-docker-run:
	docker compose --env-file .env -f "$(PYTHON_APP)/docker-compose.dev.yml" --profile api up --build

python-rag-run:
	RAG_ENABLED=true docker compose --env-file .env -f "$(PYTHON_APP)/docker-compose.dev.yml" --profile api --profile rag up --build

python-e2e:
	./scripts/e2e-smoke.sh
