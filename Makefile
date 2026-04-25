PYTHON ?= python3

.PHONY: env demo demo-stale demo-query demo-nlp-vs-llm test zip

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
	@echo "==> Polling until all documents are DONE (5min budget)..."
	@start=$$(date +%s); \
	while true; do \
	  elapsed=$$(($$(date +%s) - start)); \
	  line=""; \
	  all_done=1; \
	  for size in small medium large; do \
	    s=$$(curl -fsS http://localhost:8080/documents/demo-$$size/status 2>/dev/null || echo '{}'); \
	    status=$$(echo "$$s" | jq -r '.status // "?"'); \
	    cls=$$(echo "$$s" | jq -r '.classified_count // 0'); \
	    tot=$$(echo "$$s" | jq -r '.total_tokens // "?"'); \
	    line="$$line  demo-$$size: $$status ($$cls/$$tot)"; \
	    [ "$$status" = "DONE" ] || all_done=0; \
	  done; \
	  printf "    [+%3ds]%s\n" $$elapsed "$$line"; \
	  [ $$all_done -eq 1 ] && break; \
	  [ $$elapsed -ge 300 ] && { echo "    timeout"; break; }; \
	  sleep 2; \
	done
	@echo ""
	@echo "==> Final status:"
	@for size in small medium large; do \
	  echo "--- demo-$$size ---"; \
	  curl -fsS http://localhost:8080/documents/demo-$$size/status \
	    | jq '{status, total_tokens, classified_count, durations}'; \
	done

demo-stale:
	@test -f .env || { echo "Error: .env not found. Run: cp .env.example .env  (and set OPENAI_API_KEY)"; exit 1; }
	docker compose up -d --build
	@echo ""
	@echo "==> Waiting for api to be healthy..."
	@until curl -fsS http://localhost:8080/healthz >/dev/null 2>&1; do sleep 1; done
	@echo "    api ready"
	@echo ""
	@echo "==> Step 1: submit demo-stale (Run #1) using large.txt"
	@TEXT=$$(jq -Rs . < demo_documents/large.txt); \
	curl -fsS -XPOST http://localhost:8080/process \
	  -H 'Content-Type: application/json' \
	  -d "{\"document_id\":\"demo-stale\",\"text\":$$TEXT}" \
	  | jq '{run_id, document_id}'
	@echo ""
	@echo "==> Step 2: wait for extraction to finish (total_tokens > 0, 60s budget)"
	@for i in $$(seq 1 120); do \
	  s=$$(curl -fsS http://localhost:8080/documents/demo-stale/status 2>/dev/null || echo '{}'); \
	  tot=$$(echo "$$s" | jq -r '.total_tokens // 0'); \
	  if [ "$$tot" != "0" ] && [ "$$tot" != "null" ]; then \
	    echo "$$s" | jq '{status, total_tokens, classified_count}'; \
	    break; \
	  fi; \
	  sleep 0.5; \
	done
	@echo ""
	@echo "==> Step 3: stop llm-service (Run #1's classifications stuck in Kafka)"
	docker compose stop llm-service
	@echo ""
	@echo "==> Step 4: submit demo-stale (Run #2) — bumps current_run_id"
	@TEXT=$$(jq -Rs . < demo_documents/large.txt); \
	curl -fsS -XPOST http://localhost:8080/process \
	  -H 'Content-Type: application/json' \
	  -d "{\"document_id\":\"demo-stale\",\"text\":$$TEXT}" \
	  | jq '{run_id, document_id}'
	@echo ""
	@echo "==> Step 5: restart llm-service — Run #1 leftovers should fence-drop"
	docker compose start llm-service
	@echo ""
	@echo "==> Step 6: poll until DONE (5min budget)"
	@start=$$(date +%s); \
	while true; do \
	  elapsed=$$(($$(date +%s) - start)); \
	  s=$$(curl -fsS http://localhost:8080/documents/demo-stale/status 2>/dev/null || echo '{}'); \
	  status=$$(echo "$$s" | jq -r '.status // "?"'); \
	  cls=$$(echo "$$s" | jq -r '.classified_count // 0'); \
	  tot=$$(echo "$$s" | jq -r '.total_tokens // "?"'); \
	  printf "    [+%3ds]  demo-stale: %s (%s/%s)\n" $$elapsed "$$status" "$$cls" "$$tot"; \
	  [ "$$status" = "DONE" ] && break; \
	  [ $$elapsed -ge 300 ] && { echo "    timeout"; break; }; \
	  sleep 2; \
	done
	@echo ""
	@echo "==> Stale-drop log lines from llm-service:"
	@count=$$(docker compose logs llm-service 2>&1 | grep -c "stale message dropped" || true); \
	echo "    captured $$count stale-drop log lines total (showing most recent 20):"; \
	matches=$$(docker compose logs llm-service 2>&1 | grep "stale message dropped" | tail -20); \
	if [ -z "$$matches" ]; then echo "    (none)"; else echo "$$matches"; fi
	@echo ""
	@echo "==> Final status:"
	@curl -fsS http://localhost:8080/documents/demo-stale/status \
	  | jq '{status, total_tokens, classified_count, durations}'

demo-query:
	@test -f .env || { echo "Error: .env not found. Run: cp .env.example .env  (and set OPENAI_API_KEY)"; exit 1; }
	docker compose up -d --build
	@echo ""
	@echo "==> Waiting for api to be healthy..."
	@until curl -fsS http://localhost:8080/healthz >/dev/null 2>&1; do sleep 1; done
	@echo "    api ready"
	@echo ""
	@echo "==> Submit demo-query (small.txt)"
	@TEXT=$$(jq -Rs . < demo_documents/small.txt); \
	curl -fsS -XPOST http://localhost:8080/process \
	  -H 'Content-Type: application/json' \
	  -d "{\"document_id\":\"demo-query\",\"text\":$$TEXT}" >/dev/null \
	  && echo "    submitted: demo-query"
	@echo ""
	@echo "==> Wait for DONE (60s budget)"
	@for i in $$(seq 1 60); do \
	  s=$$(curl -fsS http://localhost:8080/documents/demo-query/status 2>/dev/null || echo '{}'); \
	  status=$$(echo "$$s" | jq -r '.status // "?"'); \
	  if [ "$$status" = "DONE" ]; then echo "    demo-query: DONE"; break; fi; \
	  sleep 1; \
	done
	@echo ""
	@echo "==> Query 1: all tokens (limit=20)"
	@curl -fsS 'http://localhost:8080/documents/demo-query/tokens?limit=20' \
	  | jq '{total, items: [.items[] | {text, nlp_label, llm_classification}]}'
	@echo ""
	@echo "==> Query 2: classification=PERSON"
	@curl -fsS 'http://localhost:8080/documents/demo-query/tokens?classification=PERSON' \
	  | jq '{total, items: [.items[] | {text, nlp_label, llm_classification}]}'
	@echo ""
	@echo "==> Query 3: classification=COMPANY"
	@curl -fsS 'http://localhost:8080/documents/demo-query/tokens?classification=COMPANY' \
	  | jq '{total, items: [.items[] | {text, nlp_label, llm_classification}]}'
	@echo ""
	@echo "==> Query 4: classification=DATE"
	@curl -fsS 'http://localhost:8080/documents/demo-query/tokens?classification=DATE' \
	  | jq '{total, items: [.items[] | {text, nlp_label, llm_classification}]}'
	@echo ""
	@echo "==> Query 5: pagination, limit=2 offset=0"
	@curl -fsS 'http://localhost:8080/documents/demo-query/tokens?limit=2&offset=0' \
	  | jq '{total, limit, offset, items: [.items[] | {text, nlp_label, llm_classification}]}'
	@echo ""
	@echo "==> Query 6: pagination, limit=2 offset=2"
	@curl -fsS 'http://localhost:8080/documents/demo-query/tokens?limit=2&offset=2' \
	  | jq '{total, limit, offset, items: [.items[] | {text, nlp_label, llm_classification}]}'

demo-nlp-vs-llm:
	@test -f .env || { echo "Error: .env not found. Run: cp .env.example .env  (and set OPENAI_API_KEY)"; exit 1; }
	docker compose up -d --build
	@echo ""
	@echo "==> Waiting for api to be healthy..."
	@until curl -fsS http://localhost:8080/healthz >/dev/null 2>&1; do sleep 1; done
	@echo "    api ready"
	@echo ""
	@echo "==> Submit demo-nlp-vs-llm (small.txt)"
	@TEXT=$$(jq -Rs . < demo_documents/small.txt); \
	curl -fsS -XPOST http://localhost:8080/process \
	  -H 'Content-Type: application/json' \
	  -d "{\"document_id\":\"demo-nlp-vs-llm\",\"text\":$$TEXT}" >/dev/null \
	  && echo "    submitted: demo-nlp-vs-llm"
	@echo ""
	@echo "==> Wait for DONE (60s budget)"
	@for i in $$(seq 1 60); do \
	  s=$$(curl -fsS http://localhost:8080/documents/demo-nlp-vs-llm/status 2>/dev/null || echo '{}'); \
	  status=$$(echo "$$s" | jq -r '.status // "?"'); \
	  if [ "$$status" = "DONE" ]; then echo "    demo-nlp-vs-llm: DONE"; break; fi; \
	  sleep 1; \
	done
	@echo ""
	@echo "==> All tokens (text | nlp_label | llm_classification):"
	@curl -fsS 'http://localhost:8080/documents/demo-nlp-vs-llm/tokens?limit=500' \
	  | jq -r '.items[] | "    \(.text)\t|\t\(.nlp_label)\t|\t\(.llm_classification)"'
	@echo ""
	@echo "==> Disagreements only:"
	@curl -fsS 'http://localhost:8080/documents/demo-nlp-vs-llm/tokens?limit=500' \
	  | jq -r '.items[] | select(.nlp_label != .llm_classification) | "    \(.text)\t|\t\(.nlp_label)\t|\t\(.llm_classification)"'
	@echo ""

test:
	@test -d .venv || $(PYTHON) -m venv .venv
	@.venv/bin/python -c "import pytest, testcontainers" 2>/dev/null || .venv/bin/pip install -q -e '.[dev]'
	@.venv/bin/python -c "import spacy; spacy.load('en_core_web_sm')" 2>/dev/null || .venv/bin/python -m spacy download en_core_web_sm
	.venv/bin/python -m pytest tests/integration -x -v

# Bundle the project for emailing. Uses git archive against HEAD, so the
# zip contains exactly the tracked files — .env (with the API key), .venv,
# .idea, __pycache__ etc. are all excluded automatically.
zip:
	@if [ -n "$$(git status --porcelain)" ]; then \
	  echo "Warning: working tree has uncommitted changes; zip reflects HEAD only"; \
	fi
	@git archive --format=zip --prefix=sayari-home-assignment/ -o sayari-home-assignment.zip HEAD
	@du -h sayari-home-assignment.zip
