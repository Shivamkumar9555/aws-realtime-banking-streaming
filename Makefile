.PHONY: test lint package up down produce monitor tf-validate

test:
	pytest

lint:
	ruff check src tests scripts

package:
	python scripts/package_spark_job.py

up:
	docker compose up -d --build

down:
	docker compose down -v

produce:
	python -m producer.transaction_producer --count 60 --rate 5 --include-dlq

monitor:
	python -m consumers.alert_monitor --from-beginning

tf-validate:
	cd infra/terraform && terraform fmt -check -recursive && terraform init -backend=false && terraform validate
