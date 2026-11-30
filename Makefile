.PHONY: up down logs producer consumer sales batch streaming clean

up:            ## start kafka + kafka-ui
	docker compose up -d

down:          ## stop everything
	docker compose --profile pipeline --profile batch --profile streaming down -v

logs:          ## tail kafka logs
	docker logs -f orders-kafka

producer:      ## send 20 events
	docker compose --profile pipeline run --rm producer

consumer:      ## consume with a 10s idle timeout
	docker compose --profile pipeline run --rm consumer

sales:         ## generate data/sales.csv
	python scripts/generate_sales.py --rows 50000

batch:         ## run the Spark batch job
	docker compose --profile batch up -d spark-master spark-worker
	docker compose --profile batch run --rm spark-batch

streaming:     ## run Spark Structured Streaming
	docker compose --profile streaming up spark-streaming

clean:         ## remove generated data
	rm -rf data/out data/sales.csv
