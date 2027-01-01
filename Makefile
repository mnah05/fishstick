COMPOSE := docker compose -p fishstick-dev -f .docker/docker-compose.dev.yml
TEST_COMPOSE := docker compose -p fishstick-test -f .docker/docker-compose.dev.yml --profile test
SCHEDULERS ?= 2
WORKERS ?= 3

.PHONY: help config up down logs ps health test test-config
help:
	@echo 'make up | down | logs | ps | health | test | config | test-config'
	@echo 'Guide: .docker/DEVELOPMENT.md'

config:
	$(COMPOSE) config --quiet

up: config
	$(COMPOSE) up -d --build --wait --wait-timeout 180 --scale schedular=$(SCHEDULERS) --scale worker=$(WORKERS) postgres migrate api schedular worker watcher

down:
	$(COMPOSE) down

logs:
	$(COMPOSE) logs -f --tail=100

ps:
	$(COMPOSE) ps -a

health:
	$(COMPOSE) exec -T api wget -qO- http://127.0.0.1:8080/v1/health/db

test:
	@set -eu; trap '$(TEST_COMPOSE) down -v --remove-orphans' EXIT; $(TEST_COMPOSE) up --build --abort-on-container-exit --exit-code-from tests tests

test-config:
	@WORKER_STUB_DELAY= $(TEST_COMPOSE) config --format json | \
		jq -es '.[0].services | [.postgres, .["test-postgres"]] | all(.[]; .healthcheck.test[1] | contains("-h 127.0.0.1"))'
	@WORKER_STUB_DELAY= $(COMPOSE) config --format json | \
		jq -es '.[0].services.worker.environment.WORKER_STUB_DELAY == "0s"'
	@WORKER_STUB_DELAY=5s $(COMPOSE) config --format json | \
		jq -es '.[0].services.worker.environment.WORKER_STUB_DELAY == "5s"'
