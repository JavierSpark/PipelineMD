# Event Streaming Doctor
#
#   make up     build images, start the stack and wait until healthy
#   make down   stop and remove the containers (volumes are kept)
#   make clean  stop and remove containers and volumes
#   make logs   follow container logs
#   make test   run all Go unit tests
#   make test-java          run the doctor's unit tests (cd doctor && ./gradlew test)
#   make test-integration   run tests that need the compose stack (make up first)
#   make loadtest-steady    k6 steady scenario against the running stack
#   make loadtest-spike     k6 spike scenario (pass K6_ARGS="-e RATE=..." to tune)
#   make fault-load         15 min of steady load shaped for fault checks (see faults/)
#   make collect            build the doctor image if needed and write an evidence bundle to evidence/
#   make kb                 start Ollama, pull the embedding model, index the runbooks, run the retrieval test set
#   make diagnose           collect and diagnose with the configured LLM (ARGS="--dry-run" to skip the model)
#   make eval               inject every fault under load, diagnose, score, and regenerate docs/eval.md (EVAL_ARGS="--repeats 1")
#   make demo               set up as needed, inject one fault, watch its metric, run the doctor (FAULT=missing_index)

SHELL   := /bin/bash
COMPOSE ?= docker compose
GO      ?= go
# k6 runs in a container on the compose network so it reaches ingest:8080 and
# consumer:8081 directly instead of through the host port forwarding.
K6      ?= docker run --rm -i --network pipelinemd_default \
             --user $(shell id -u):$(shell id -g) \
             -v $(CURDIR)/loadtest:/loadtest -w /loadtest grafana/k6:1.1.0
K6_ARGS ?=
STAMP   := $(shell date +%Y%m%d-%H%M%S)

.PHONY: up down clean logs ps test test-java test-integration build loadtest-steady loadtest-spike fault-load collect kb diagnose eval demo

up:
	$(COMPOSE) up -d --build --wait --wait-timeout 180
	$(COMPOSE) ps

down:
	$(COMPOSE) down

clean:
	$(COMPOSE) --profile local-llm down -v

logs:
	$(COMPOSE) logs -f --tail=100

ps:
	$(COMPOSE) ps

test:
	$(GO) vet ./...
	$(GO) test ./...

test-java:
	cd doctor && ./gradlew -q test

test-integration:
	$(GO) test -tags integration -count=1 -v ./ingest/ ./consumer/
	cd doctor && DOCTOR_INTEGRATION=1 ./gradlew -q test --tests '*IT' --rerun

build:
	$(COMPOSE) build

# pipefail so a failed threshold (non-zero k6 exit) fails the target despite tee.
loadtest-steady:
	@mkdir -p loadtest/results
	set -o pipefail; $(K6) run $(K6_ARGS) --summary-export=results/steady-$(STAMP).json steady.js | tee loadtest/results/steady-$(STAMP).txt

loadtest-spike:
	@mkdir -p loadtest/results
	set -o pipefail; $(K6) run $(K6_ARGS) --summary-export=results/spike-$(STAMP).json spike.js | tee loadtest/results/spike-$(STAMP).txt

# Load for fault injection: 7-day read window so the rollup query depends on
# the (user_id, minute) index, 20% repeated events so Redis evictions turn
# into consumer duplicates, thresholds off because faults are meant to break them.
fault-load:
	$(MAKE) loadtest-steady K6_ARGS="--no-thresholds -e DURATION=15m -e READ_WINDOW=168 -e DUP_PCT=20 $(K6_ARGS)"

# The bind-mount source must exist on the host first; Docker on Colima cannot create it.
collect:
	@mkdir -p evidence
	$(COMPOSE) run --rm --build doctor collect $(ARGS)

# Local embeddings by default. With EMBED_BASE_URL set in the shell or .env
# (a hosted endpoint) Ollama is not started and nothing is pulled; otherwise
# it pulls EMBED_MODEL, the same model compose passes to the doctor.
kb:
	@set -a; [ -f .env ] && . ./.env; set +a; \
	if [ -z "$$EMBED_BASE_URL" ]; then \
	  $(COMPOSE) --profile local-llm up -d --wait ollama && \
	  docker exec pipelinemd-ollama ollama pull $${EMBED_MODEL:-nomic-embed-text}; \
	fi
	$(COMPOSE) run --rm --build doctor index
	$(COMPOSE) run --rm doctor search --eval /runbooks/retrieval-test.json

diagnose:
	@mkdir -p evidence
	$(COMPOSE) run --rm --build doctor diagnose $(ARGS)

# Brings the stack up, seeds, pulls local models and indexes as needed, so it
# also works straight after `make clean`. Expect several hours with a local model on CPU.
eval:
	python3 eval/eval.py $(EVAL_ARGS)

# Scripted demo for recording; same setup as eval, so it works on a fresh clone.
FAULT ?= consumer_lag
demo:
	python3 demo/demo.py $(FAULT)
