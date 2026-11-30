.PHONY: test dev sample up down

test:
	python -m pytest -q

sample:
	python scripts/make_sample_data.py --root data

dev:
	python scripts/dev_up.py

up:
	docker compose up --build

down:
	docker compose down
