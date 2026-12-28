#!/bin/bash
# Topics créés explicitement : la création automatique est désactivée sur les brokers.
set -e
B=kafka-1:9092,kafka-2:9092,kafka-3:9092
for t in web-access:6 auth-events:6 network-flows:6 dead-letter:1; do
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server $B --create --if-not-exists \
    --topic "${t%%:*}" --partitions "${t##*:}" --replication-factor 3 --config min.insync.replicas=2
done
/opt/kafka/bin/kafka-topics.sh --bootstrap-server $B --describe
