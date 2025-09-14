# Repository Guidelines

## Project Structure & Module Organization
- `services/`: runtime services (clock, data collectors, qlib online, decision, execution).
- `infrastructure/`: Kafka and ClickHouse clients and tooling.
- `scripts/`: ops utilities (start/stop, health checks, quick start).
- `configs/`: environment configs (`dev.yaml`, `base.py`, vendor tokens).
- `research/`: offline training and experiments.
- `docs/`: architecture and planning notes.

## Build, Test, and Development Commands
- Install: `pip install -r requirements.txt`
- Init env: `python init.py --env dev`
- Start services: `python scripts/start_services.py --env dev --services clock,tiger_collector,qlib_online`
- Health check: `python scripts/health_check.py --env dev --detailed`
- Stop all: `python scripts/kill_switch.py --env dev --action stop_all`
- Tests: `pytest -q` (single test: `pytest tests/services/clock/test_clock_service.py -k minute_close`)

## Coding Style & Naming Conventions
- Language: Python 3.10+. Format with `black`; lint with `ruff`; type-check with `mypy`.
- Run locally: `black . && ruff check . && mypy services infrastructure`.
- Naming: modules/functions `snake_case`; classes `PascalCase`; constants `UPPER_CASE`.
- Config: keep defaults in `configs/base.py` and env-specific in `configs/dev.yaml`. Do not hardcode secrets.
- Logging: use `structlog`; prefer structured fields over string concatenation.

## Testing Guidelines
- Frameworks: `pytest`, `pytest-asyncio`, `pytest-mock`.
- Layout: mirror source paths under `tests/` (e.g., `tests/services/clock/test_clock_service.py`).
- Conventions: files `test_*.py`; functions `test_*`; mark async tests with `pytest.mark.asyncio`.
- Aim for meaningful coverage across critical paths (clock events, Kafka I/O, order flow).

## Commit & Pull Request Guidelines
- Commit style (Conventional): `feat:`, `fix:`, `docs:`, `refactor:`, `test:`, `infra:`, `chore:` with optional scope, e.g., `feat(services/clock): add minute watermark`.
- PRs must include: clear description, testing steps, linked issues, config changes noted (`configs/*`), and relevant logs/screenshots.
- Before pushing: `black . && ruff check . && mypy ... && pytest -q`.

## Security & Configuration Tips
- Never commit secrets (e.g., `configs/tiger_openapi_token.properties`). Use environment variables or `.env` loaded via `python-dotenv`.
- Validate external endpoints and sanitize logs of PII/API keys.
- Review `docs/ARCHITECTURE.md` for component boundaries and data flow before major changes.

