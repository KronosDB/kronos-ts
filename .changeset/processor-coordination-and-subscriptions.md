---
"@kronos-ts/core": minor
"@kronos-ts/postgres": minor
"@kronos-ts/rabbitmq": minor
---

PostgreSQL automatically redistributes existing processor segments across live replicas. Use the optional positive integer `capacity` on each PostgreSQL token store to weight its share (default 1). Bootstrap the new membership table before deployment or use buildProcessorMembersDDL for manual migrations. Set balancing to false on the token store for manual placement or during a mixed-version rollout.

RabbitMQ subscriptions wait for registration before the initial query, honor local-first routing, reconcile stale subscribers and report delivery failures. Reconnect and resubscribe after a disconnect.
