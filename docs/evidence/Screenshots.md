# Screenshots: one message through the system

Captured on 2026-12-16 with both applications started as described in the README (`dotnet run`, Development
environment), the docker compose environment and the optional Kafka UI (`docker compose --profile ui up -d`).
The screenshots were taken with headless Microsoft Edge. All of them follow the same message,
`aa4e5660-3611-4160-ae43-0be515e35d6a`, from the HTTP request to the database row. The failure scenarios
(Kafka down, SQL Server down, poison messages, restarts) are documented with logs and command output in
[E2E-Scenarios.md](E2E-Scenarios.md).

## 1. Publish through Swagger UI: `POST /api/messages` returns 202 Accepted

The response contains the generated `messageId` and the partition and offset Kafka assigned. The
`X-Correlation-ID` response header was generated because the request did not send one.

![Swagger UI: request body and 202 response](screenshots/01-swagger-publish-202.png)

Publisher log for this request:

```text
[2026-12-16 15:11:56.217 +05:30 INF] Messaging.Publisher.Api.Kafka.KafkaMessagePublisher: Published message aa4e5660-3611-4160-ae43-0be515e35d6a to messages partition 1 at offset 7973 (key order-service, 185 bytes, Persisted) {"ActionName": "Messaging.Publisher.Api.Controllers.MessagesController.PublishAsync (Messaging.Publisher.Api)", "CorrelationId": "60452a0f-2d1e-487d-bdf6-acbe6fadfe1a", "RequestPath": "/api/messages"}
[2026-12-16 15:11:56.218 +05:30 INF] Serilog.AspNetCore.RequestLoggingMiddleware: HTTP POST /api/messages responded 202 in 60.9135 ms {"CorrelationId": "60452a0f-2d1e-487d-bdf6-acbe6fadfe1a"}
```

## 2. The topic: 3 partitions, replication factor 1, retention policy delete

Created by the publisher at start-up. The message counts include the messages of the earlier test runs.

![Kafka UI: topic overview with three partitions](screenshots/02-kafka-ui-topic.png)

## 3. The message in Kafka: the sender is the key, the value is the JSON contract

![Kafka UI: message value](screenshots/03-kafka-ui-message-value.png)

## 4. The Kafka headers: correlation ID, message ID, content type, schema version

![Kafka UI: message headers](screenshots/04-kafka-ui-message-headers.png)

## 5. Consumed and stored in SQL Server

Consumer log:

```text
[2026-12-16 15:11:56.294 +05:30 INF] Messaging.Consumer.Worker.Kafka.MessageHandlingPipeline: Stored message aa4e5660-3611-4160-ae43-0be515e35d6a from messages[1]@7973 {"KafkaTopic": "messages", "KafkaPartition": 1, "KafkaOffset": 7973, "CorrelationId": "60452a0f-2d1e-487d-bdf6-acbe6fadfe1a"}
```

`SELECT Id, MessageId, Content, Sender, CorrelationId, KafkaTopic, KafkaPartition, KafkaOffset, CreatedAtUtc, ConsumedAtUtc FROM dbo.Messages WHERE MessageId = 'aa4e5660-3611-4160-ae43-0be515e35d6a'`:

| Id | MessageId | Content | Sender | CorrelationId | KafkaTopic | KafkaPartition | KafkaOffset | CreatedAtUtc | ConsumedAtUtc |
|---|---|---|---|---|---|---|---|---|---|
| 35784 | AA4E5660-3611-4160-AE43-0BE515E35D6A | Order 1234 has been placed | order-service | 60452a0f-2d1e-487d-bdf6-acbe6fadfe1a | messages | 1 | 7973 | 2026-12-16 09:41:56.1580825 | 2026-12-16 09:41:56.2192315 |

`CreatedAtUtc` is set by the publisher when it creates the event, `ConsumedAtUtc` by the consumer just before the
INSERT (both UTC; the logs use local time, UTC+05:30). The consumer was processing the message about 60 ms after
the publisher created it, 2 ms after Kafka acknowledged it.

## 6. Offset committed after the insert: consumer group lag 0

The consumer committed offset 7974 (the processed offset + 1) on partition 1 after the row was stored.
Current offset equals end offset on every partition.

![Kafka UI: consumer group messages-consumer with lag 0](screenshots/05-kafka-ui-consumer-group.png)
