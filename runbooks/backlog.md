# Queue backlog, pending orders and slow dispatch

Evidence: pending orders above 50, or oldest pending age above 10 seconds.
Check whether workers were deliberately paused, whether processing delay was injected,
and whether the Kafka outbox is waiting on a broker. Restore a deliberately injected
delay manually. If the broker is healthy and workers are running, increase local
worker concurrency by one, up to four. This does not add CPU capacity or couriers.
If all four workers are busy, reduce admission by five requests/sec, never below five.
Only the fixed controller may perform those two actions. Respect the 60-second cooldown.
Inspect 429 responses, queue age and completed/sec during recovery. Restore defaults
manually after the exercise. Never increase the queue limit to hide slow processing.
