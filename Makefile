.PHONY: up down logs test report clean

up:            ## build and start everything
	docker compose up -d --build

down:          ## stop, keep data
	docker compose down

clean:         ## stop and delete InfluxDB data and Spark checkpoints
	docker compose down -v

logs:
	docker compose logs -f spark simulator

test:
	pytest -q

report:        ## summarise the last 5 minutes from InfluxDB
	docker compose exec spark python3 -m iot_pipeline.report --minutes 5
