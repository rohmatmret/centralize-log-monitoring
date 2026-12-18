.PHONY: init-env up up-debug down restart ps logs test test-unit test-integration test-all simulate-failures load-test benchmark demo build clean

COMPOSE := docker compose
COMPOSE_DEBUG := docker compose -f docker-compose.yml -f docker-compose.debug.yml

init-env:
	@if [ ! -f .env ]; then \
		cp .env.example .env; \
		echo "Created .env from .env.example (customize credentials before production use)"; \
	else \
		echo ".env already exists"; \
	fi

up: init-env
	$(COMPOSE) up -d --build

up-debug: init-env
	$(COMPOSE_DEBUG) up -d --build

down:
	$(COMPOSE) down

clean:
	$(COMPOSE) down -v --remove-orphans

ps:
	$(COMPOSE) ps

logs:
	$(COMPOSE) logs -f --tail=100

test-unit:
	go test -v -race ./...

test-integration: init-env
	$(COMPOSE_DEBUG) up -d --build
	go test -v -tags=integration ./tests/integration/...

test-all: test-unit test-integration

test: test-all

simulate-failures:
	./scripts/failure-simulation/run-scenarios.sh

load-test:
	go run ./scripts/load-test -rate=$${RATE:-100} -duration=$${DURATION:-30s}

benchmark:
	./scripts/benchmark/run-benchmark.sh 100 1500 1000 5000

demo:
	./scripts/demo.sh

build:
	go build ./...
