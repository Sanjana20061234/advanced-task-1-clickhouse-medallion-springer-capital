.PHONY: env up down reset bootstrap-nifi batch stream dbt verify demo bad-csvs

env:
	@if [ ! -f .env ]; then python scripts/generate_env.py; else echo ".env already exists"; fi

up: env
	docker compose up -d --build
	@echo "Waiting for all services to become healthy..."
	docker compose ps

bootstrap-nifi:
	python nifi/bootstrap_flow.py

batch:
	docker exec medallion-airflow-scheduler airflow dags trigger batch_customer_care_to_clickhouse

stream:
	docker exec medallion-replayer python /app/replay.py --rate 20

dbt:
	docker exec medallion-airflow-scheduler dbt run --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt
	docker exec medallion-airflow-scheduler dbt test --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt

verify:
	bash scripts/verify.sh

bad-csvs:
	python tests/make_bad_csvs.py

demo: env
	bash scripts/demo.sh

down:
	docker compose down

reset:
	docker compose down -v
