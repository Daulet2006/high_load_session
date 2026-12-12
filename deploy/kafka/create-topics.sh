#!/bin/bash
# Creates all topics: 6 partitions (parallelism), replication factor 3
# (survives broker loss), min.insync.replicas=2 (acks=all needs 2 copies).
set -e
BS=kafka-1:9092
K=/opt/kafka/bin/kafka-topics.sh

create() { # name partitions [extra configs...]
  local name=$1 parts=$2; shift 2
  $K --bootstrap-server $BS --create --if-not-exists --topic "$name" \
     --partitions "$parts" --replication-factor 3 --config min.insync.replicas=2 "$@"
}

# Saga topics, key = order_id -> all events of one order in one partition, in order.
create order.events      6
create payment.commands  6
create payment.events    6
create inventory.events  6

# Log-compacted topics, key = sku: Kafka keeps at least the LAST record per key
# forever, so the topic is a durable table of "current stock per sku" that a
# brand-new consumer can replay to rebuild its state.
create stock.changes    6 --config cleanup.policy=compact --config min.cleanable.dirty.ratio=0.1 --config segment.ms=60000
create product.catalog  6 --config cleanup.policy=compact --config min.cleanable.dirty.ratio=0.1 --config segment.ms=60000

# Dead-letter queue of channel-sync-service.
create stock.sync.dlq   3 --config retention.ms=1209600000

$K --bootstrap-server $BS --describe --topic order.events
echo "topics ready"
