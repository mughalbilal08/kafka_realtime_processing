## Runbook (Day-to-day commands)

### Start Kafka
docker compose -f docker/docker-compose.yml up -d

### Stop Kafka
docker compose -f docker/docker-compose.yml down

### Producer (OpenSky -> Kafka raw)
python producer/flight_producer.py

### Processing Consumer (raw -> processed + DLQ)
python consumer/processing_consumer.py

### Snowflake Sink (processed -> Snowflake)
python consumer/snowflake_consumer.py

### Verify messages (sample 3)
docker exec -it kafka bash -lc "kafka-console-consumer --bootstrap-server localhost:9092 --topic flight_processed_events --from-beginning --max-messages 3"
docker exec -it kafka bash -lc "kafka-console-consumer --bootstrap-server localhost:9092 --topic flight_dlq --from-beginning --max-messages 3"
