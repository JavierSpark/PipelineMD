# Event Streaming Doctor
#
#   make up     start Kafka, Redis and Postgres and wait until healthy
#   make down   stop and remove the containers (volumes are kept)
#   make clean  stop and remove containers and volumes
#   make logs   follow container logs
#   make test   run all Go tests (Java tests are added with the doctor)

COMPOSE ?= docker compose
GO      ?= go

.PHONY: up down clean logs ps test

up:
	$(COMPOSE) up -d --wait --wait-timeout 180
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
