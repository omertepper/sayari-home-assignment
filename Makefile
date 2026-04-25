PYTHON ?= python3

.PHONY: env demo test

env:
	docker compose up --build

demo:
	@test -f .env || { echo "Error: .env not found. Run: cp .env.example .env  (and set OPENAI_API_KEY)"; exit 1; }
	docker compose up -d --build
	@echo ""
	@echo "==> Waiting for api to be healthy..."
	@until curl -fsS http://localhost:8080/healthz >/dev/null 2>&1; do sleep 1; done
	@echo "    api ready"
	@echo ""
	@echo "==> Submitting small / medium / large documents in parallel..."
	@for size in small medium large; do \
	  TEXT=$$(jq -Rs . < demo_documents/$$size.txt); \
	  curl -fsS -XPOST http://localhost:8080/process \
	    -H 'Content-Type: application/json' \
	    -d "{\"document_id\":\"demo-$$size\",\"text\":$$TEXT}" >/dev/null \
	    && echo "    submitted: demo-$$size" & \
	done; wait
	@echo ""
	@echo "==> Polling until each document is DONE (90s budget each)..."
	@for size in small medium large; do \
	  for i in $$(seq 1 90); do \
	    [ "$$(curl -fsS http://localhost:8080/documents/demo-$$size/status | jq -r .status)" = "DONE" ] && break; \
	    sleep 1; \
	  done; \
	  echo "    demo-$$size: $$(curl -fsS http://localhost:8080/documents/demo-$$size/status | jq -r .status)"; \
	done
	@echo ""
	@echo "==> Final status:"
	@for size in small medium large; do \
	  echo "--- demo-$$size ---"; \
	  curl -fsS http://localhost:8080/documents/demo-$$size/status \
	    | jq '{status, total_tokens, classified_count, durations}'; \
	done

test:
	@test -d .venv || $(PYTHON) -m venv .venv
	@.venv/bin/python -c "import pytest, testcontainers" 2>/dev/null || .venv/bin/pip install -q -e '.[dev]'
	@.venv/bin/python -c "import spacy; spacy.load('en_core_web_sm')" 2>/dev/null || .venv/bin/python -m spacy download en_core_web_sm
	.venv/bin/python -m pytest tests/integration -x -v
