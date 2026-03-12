SHELL := /bin/zsh

bootstrap:
	docker exec nifi sh -lc 'python3 /opt/nifi/demo-scripts/bootstrap_nifi_demo.py'

up:
	docker compose up --build -d

down:
	docker compose down

reset:
	docker compose down -v

logs:
	docker compose logs -f nifi postgres pipeline-metrics-bridge otel-collector prometheus grafana

logs-monitoring:
	docker compose logs -f pipeline-metrics-bridge otel-collector prometheus grafana

ps:
	docker compose ps
