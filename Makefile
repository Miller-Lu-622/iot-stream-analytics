.PHONY: up down logs test test-spark report clean hdfs-ls sql lake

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

hdfs-ls:       ## what is on HDFS: the lake's tables, gateway files, checkpoints
	docker compose exec namenode hdfs dfs -du -h /iot/warehouse/iot /iot/landing /iot/landed /iot/checkpoints

SPARK_SQL = docker compose exec -w /tmp batch /opt/spark/bin/spark-sql --master local[1] -S -e

sql:           ## latest per-minute site reports from the Iceberg lake
	$(SPARK_SQL) "SELECT minute, site, readings, devices, round(completeness, 4) AS completeness, \
	  late_readings, file_readings FROM lake.iot.site_minute ORDER BY minute DESC, site LIMIT 16"

lake:          ## the readings table: snapshots, files per hour, and a query as of 5 minutes ago
	$(SPARK_SQL) "SELECT committed_at, snapshot_id, operation, summary['added-data-files'] AS added_files \
	  FROM lake.iot.readings.snapshots ORDER BY committed_at DESC LIMIT 8"
	$(SPARK_SQL) "SELECT timestamp_seconds(partition.event_time_hour * 3600) AS hour, count(*) AS files, \
	  round(sum(file_size_in_bytes) / 1048576, 1) AS mb FROM lake.iot.readings.files GROUP BY 1 ORDER BY 1"
	$(SPARK_SQL) "SELECT count(*) AS readings_now FROM lake.iot.readings"
	$(SPARK_SQL) "SELECT count(*) AS readings_5_min_ago FROM lake.iot.readings \
	  FOR TIMESTAMP AS OF current_timestamp() - INTERVAL 5 MINUTES"
