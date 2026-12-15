.PHONY: up down logs test test-spark report clean hdfs-ls sql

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

test-spark:    ## the tests that need Spark, inside the Spark image
	docker compose run --rm --no-deps -u root -v "$$PWD/tests:/work/tests" -w /work --entrypoint bash batch -c \
	  'pip install -q --target /tmp/pt pytest >/dev/null && PYTHONPATH=/opt/app:/tmp/pt:/opt/spark/python:$$(ls /opt/spark/python/lib/py4j-*.zip) python3 -m pytest -q -p no:cacheprovider tests'

report:        ## summarise the last 5 minutes from InfluxDB
	docker compose exec spark python3 -m iot_pipeline.report --minutes 5

hdfs-ls:       ## what is on HDFS
	docker compose exec namenode hdfs dfs -du -h /iot/raw/readings /iot/reports/site_minute
	docker compose exec namenode hdfs dfs -ls /iot/raw/readings

sql:           ## latest per-minute batch report, straight from HDFS with Spark SQL
	docker compose exec -w /tmp batch /opt/spark/bin/spark-sql --master local[1] -S -e \
	  "SELECT minute, site, readings, devices, round(completeness, 4) AS completeness, late_readings, duplicates \
	   FROM parquet.\`hdfs://namenode:8020/iot/reports/site_minute\` ORDER BY minute DESC, site LIMIT 16"
