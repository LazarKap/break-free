#!/bin/bash

TOPIC=${1:-user-events}

echo "Monitoring Kafka messages on topic: $TOPIC"
echo "Waiting for messages..."
echo "----------------------------------------"

docker exec -it break-free-kafka-1 kafka-console-consumer --topic $TOPIC --bootstrap-server localhost:29092