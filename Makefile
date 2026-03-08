test:
	docker compose run --rm api python -m pytest tests -q -o asyncio_default_fixture_loop_scope=function

up:
	docker compose up --build

down:
	docker compose down -v
