PYTHON ?= .venv/bin/python
.PHONY: data test train api dashboard kafka monitoring stop
data:
	$(PYTHON) run.py generate
	$(PYTHON) run.py validate
test:
	$(PYTHON) run.py test
train:
	$(PYTHON) run.py train
	$(PYTHON) run.py forecast
api:
	$(PYTHON) run.py api
dashboard:
	$(PYTHON) run.py dashboard
kafka:
	bash scripts/kafka-up.sh
monitoring:
	docker compose --profile monitoring up -d
stop:
	docker compose --profile kafka --profile monitoring stop
