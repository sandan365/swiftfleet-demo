# Broker, Kafka lag, unpublished outbox and dead letters

A broker outage leaves acknowledged orders safely in the SQLite outbox. The bounded
queue eventually rejects new orders with 429. Restore the Kafka container and inspect
its logs. The publisher retries; consumers acknowledge only after durable dispatch.
Kafka consumer lag measures undispatched Kafka records; dispatch queue depth measures
unfinished backend work. They are different. Dead letters live in a local SQLite table,
not a Kafka topic. Inspect invalid events before any manual replay. Do not reset consumer
offsets or delete the outbox to suppress an alert. An unassigned consumer reports lag -1.
