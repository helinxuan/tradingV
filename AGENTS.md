# Repository Guidelines

## Project Structure & Module Organization
Core runtime services live under `services/` (clock, data_collectors, decision, execution, monitoring, qlib_online). Shared configuration schemas stay in `configs/`, while observability helpers live in `monitoring/` and Kafka/ClickHouse tooling sits in `infrastructure/`. Operational helpers are in `scripts/`, research prototypes in `research/offline/`, and supporting assets in `docs/`, `models/`, `data/`, and `logs/`.

## Build, Test, and Development Commands
- `python -m venv .venv && source .venv/bin/activate` — create and enter a Python 3.9+ virtualenv.
- `pip install -r requirements.txt` — install service and tooling dependencies (Kafka, ClickHouse, Qlib).
- `python init.py --env dev` — bootstrap local topic/config state; rerun whenever configs change.
- `python scripts/start_services.py --env dev` — launch all core services; use `--action status|logs|restart` to manage them.
- `docker compose -f infrastructure/monitoring/docker-compose.yml up -d` — bring up Prometheus/Grafana when validating telemetry.
- `pytest` — execute the fast unit/regression suite; target subsets with `pytest services/decision` during tight loops.

## Coding Style & Naming Conventions
Use 4-space indentation, type hints, and docstrings that mirror production services; Chinese or English summaries are acceptable if consistent. Modules and files should stay `snake_case`, classes `PascalCase`, and configs/metrics keys `lower_snake_case`. Run `ruff check .` for linting, `black .` for formatting, and `mypy services` before submitting to keep style uniform across services.

## Testing Guidelines
Adopt `pytest` with `pytest-asyncio` for async brokers and `pytest-mock` for Kafka/Tiger adapters. Place tests in a top-level `tests/` package mirroring the service layout (`tests/clock/test_clock_service.py`). Name test functions `test_*` and mark slow integration flows with `@pytest.mark.integration` so they can be excluded via `pytest -m "not integration"`. Keep coverage high around decision logic and adapters; add fixtures for config loading via `configs/dev.yaml`.

## Commit & Pull Request Guidelines
Commits follow the existing history: concise present-tense summaries (Chinese or English) such as “优化监控告警流程” or “Refine Grafana dashboard layout”. Group related changes per commit and avoid bundling generated data. Pull requests should explain the service or pipeline touched, list operational impacts (new topics, ports, dashboards), link relevant issues or design docs, and attach screenshots for Grafana/dashboard updates. Update `docs/` or service READMEs whenever behavior shifts.

## Security & Configuration Tips
Keep secrets in `.env` and never commit broker or Tiger credentials; rely on `python-dotenv` for local loading. Validate any change to `configs/` against each environment profile and document new environment keys. When adjusting monitoring endpoints, reflect the same ports in `infrastructure/monitoring/prometheus.yml` and confirm exposure before sharing dashboards.
