COMPOSE := docker compose
.DEFAULT_GOAL := help
.PHONY: help up configure produce reports dashboards run check replay-check down
help:
	@echo 'make run          — весь стенд, NiFi flow, 10 000 JSON, SQL, Metabase'
	@echo 'make check        — данные, витрины, NiFi и запросы всех дашбордов'
	@echo 'make replay-check — повторная доставка без дублей'
	@echo 'make down         — остановка с сохранением томов'
up:
	$(COMPOSE) up -d --build --wait postgres kafka nifi metabase
	$(COMPOSE) build runner
configure:
	$(COMPOSE) run --rm --entrypoint python3 runner /app/scripts/configure_nifi.py
produce:
	$(COMPOSE) run --rm runner
reports:
	$(COMPOSE) run --rm --entrypoint python3 runner /app/scripts/reports.py
dashboards:
	$(COMPOSE) run --rm --entrypoint python3 runner /app/scripts/metabase.py
run: up configure produce reports dashboards
check:
	$(COMPOSE) run --rm --entrypoint python3 runner /app/scripts/check.py
replay-check:
	$(COMPOSE) run --rm --entrypoint python3 runner /app/scripts/replay.py
down:
	$(COMPOSE) down
