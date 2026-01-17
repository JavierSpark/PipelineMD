# Event Streaming Doctor
#
#   make up     build images, start the stack and wait until healthy
#   make down   stop and remove the containers (volumes are kept)
#   make clean  stop and remove containers and volumes
#   make logs   follow container logs
#   make test   run all Go unit tests (Java tests are added with the doctor)
#   make test-integration   run tests that need the compose stack (make up first)

COMPOSE ?= docker compose
GO      ?= go

.PHONY: up down clean logs ps test test-integration build

up:
	$(COMPOSE) up -d --build --wait --wait-timeout 180
	$(COMPOSE) ps

down:
	$(COMPOSE) down

clean:
	$(COMPOSE) down -v

logs:
	$(COMPOSE) logs -f --tail=100

ps:
	$(COMPOSE) ps

test:
	$(GO) vet ./...
	$(GO) test ./...

test-integration:
	$(GO) test -tags integration -count=1 -v ./ingest/ ./consumer/

build:
	$(COMPOSE) build
