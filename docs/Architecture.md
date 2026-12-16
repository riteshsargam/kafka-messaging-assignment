# Architecture

## Components

```mermaid
flowchart LR
    client([HTTP client])

    subgraph publisher [Messaging.Publisher.Api - ASP.NET Core Web API]
        direction TB
        mw[CorrelationIdMiddleware<br/>GlobalExceptionHandler]
        ctrl[MessagesController<br/>POST /api/messages]
        val[PublishMessageRequestValidator]
        svc[MessagePublishingService<br/>+ HybridCache idempotency store]
        pub[KafkaMessagePublisher<br/>singleton IProducer, acks=all, idempotent]
        topicInit[TopicInitializationService<br/>creates the topic, retries]
        health[KafkaHealthCheck<br/>GET /health]
        mw --> ctrl --> val
        ctrl --> svc --> pub
    end

    subgraph kafka [Apache Kafka - KRaft, single node]
        direction TB
        topic[(topic: messages<br/>3 partitions, key = sender)]
        dlt[(topic: messages.dlt)]
        offsets[(__consumer_offsets<br/>group messages-consumer)]
    end

    subgraph consumer [Messaging.Consumer.Worker - .NET Worker Service]
        direction TB
        worker[MessageConsumerWorker<br/>poll loop, rebalances, heartbeat/lag]
        pipeline[MessageHandlingPipeline<br/>commit / rewind / dead-letter]
        proc[MessageProcessor<br/>deserialize + validate]
        repo[MessageRepository<br/>EF Core, scoped DbContext]
        dltPub[KafkaDeadLetterPublisher]
        worker --> pipeline --> proc --> repo
        pipeline --> dltPub
    end

    db[(SQL Server<br/>MessagesDb.dbo.Messages<br/>UNIQUE MessageId)]

    client -->|JSON| mw
    pub -->|produce + await ack| topic
    topicInit -. CreateTopics .-> topic
    health -. metadata .-> topic
    topic -->|consume| worker
    pipeline -->|commit after success| offsets
    dltPub --> dlt
    repo -->|INSERT, duplicate = no-op| db
```

The two applications are independent: they share only the message contract (`Messaging.Contracts`: the
`MessagePublishedEvent` JSON format, header names and size limits). Each has its own configuration, logging,
Kafka client and startup validation.

### Layering

| Application | Layer | Types |
|---|---|---|
| Publisher | HTTP | `MessagesController`, `CorrelationIdMiddleware`, `GlobalExceptionHandler`, `HealthCheckResponseWriter` |
| Publisher | Application | `PublishMessageRequestValidator`, `MessagePublishingService`, `HybridCacheIdempotencyStore`, `DeterministicMessageId` |
| Publisher | Infrastructure | `KafkaMessagePublisher`, `KafkaClientFactory`, `KafkaTopicManager`, `TopicInitializationService`, `KafkaHealthCheck` |
| Consumer | Hosting | `MessageConsumerWorker` (BackgroundService), `ConsumerMetrics` |
| Consumer | Kafka | `KafkaConsumerFactory`, `MessageHandlingPipeline`, `OffsetCommitter`, `KafkaDeadLetterPublisher`, `DeadLetterTopicInitializer` |
| Consumer | Processing | `MessageProcessor`, `MessageValidator`, `ConsumedMessage`, `ProcessingResult` |
| Consumer | Resilience | `FailureClassifier`, `ExponentialBackoffCalculator` |
| Consumer | Persistence | `MessagesDbContext`, `MessageRepository`, `SqlErrorCodes` |
| Both | Configuration | Options classes validated at startup (`ValidateDataAnnotations` + `ValidateOnStart`, plus cross-field validators) |

Every dependency is injected through an interface (`IMessagePublisher`, `IMessagePublishingService`,
`IMessageProcessor`, `IMessageRepository`, `IDeadLetterPublisher`, `IKafkaConsumerFactory`, ...), so Kafka and
SQL Server can be replaced by mocks in unit tests. Lifetimes: Kafka clients, the pipeline and the worker are
singletons; `MessagesDbContext`, the repository and the processor are scoped, with one DI scope per message
(`IServiceScopeFactory`).

## Publishing a message

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant A as Publisher API
    participant K as Kafka (messages)
    C->>A: POST /api/messages {content, sender}<br/>X-Correlation-ID (optional), Idempotency-Key (optional)
    A->>A: validate (400 field errors, 413 too large)
    A->>A: build MessagePublishedEvent<br/>messageId = new GUID (or UUIDv5 of sender + Idempotency-Key)
    A->>K: produce(key = sender, value = JSON, headers: correlation-id, message-id, ...)
    alt broker acknowledged (acks = all)
        K-->>A: delivery report: partition, offset
        A-->>C: 202 Accepted {messageId, topic, partition, offset, status}
    else not acknowledged within MessageTimeoutMs (10 s)
        A-->>C: 503 Service Unavailable (ProblemDetails, Retry-After)
    end
```

## Consuming a message: commit only when the message is finished

```mermaid
sequenceDiagram
    autonumber
    participant K as Kafka
    participant W as MessageConsumerWorker
    participant P as MessageHandlingPipeline
    participant DB as SQL Server
    participant D as messages.dlt
    W->>K: Consume() (poll)
    K-->>W: record at messages[p]@n
    W->>P: HandleAsync(record)
    P->>P: deserialize + validate (new DI scope)
    alt valid message
        P->>DB: INSERT (unique MessageId)
        alt inserted
            DB-->>P: ok
        else unique key violation 2627/2601
            DB-->>P: duplicate: treated as already processed
        end
        P->>K: Commit(n + 1)
    else malformed or invalid (permanent)
        P->>D: produce original key/value/headers + dlt-reason, dlt-original-*
        P->>K: Commit(n + 1) only after the dead-letter write succeeded
    else database or Kafka unavailable (transient)
        P->>K: Seek(messages[p]@n): no commit, the same message is next
        P-->>W: retry after exponential backoff (0.5 s ... 30 s)
        W->>K: keeps polling, so the consumer stays in the group
    end
```

### Offset decision table

| Outcome | Example | Action | Offset |
|---|---|---|---|
| Stored | New `MessageId` | Insert the row | Committed |
| Duplicate | `MessageId` already stored (redelivery, replay, offset reset) | Log "duplicate skipped" | Committed |
| Invalid | Not JSON, wrong types, blank content, unsupported `schemaVersion`, null value | Publish to `messages.dlt` | Committed after the DLT write |
| Permanent database error | CHECK or truncation error that validation missed | Publish to `messages.dlt` | Committed after the DLT write |
| Transient failure | SQL Server down or timing out, database offline, deadlock, DLT write failed | `Seek` back to the record; wait with backoff | Not committed; never skipped |
| Unexpected error | A bug (unclassified exception) | Retry 3 times, then dead-letter | Committed after the DLT write |
| Commit failure | Rebalance in progress | Logged; the offset is retried on revoke/shutdown | Redelivery becomes a duplicate |
| Fatal Kafka error | `Error.IsFatal` | Close and recreate the consumer from the committed offsets | Not applicable |

Why `Seek` matters: after `Consume()` returns record *n*, the consumer's in-memory position is already *n + 1*.
Not committing *n* is not enough: if the loop simply continued, record *n + 1* would be processed and committed,
and committing *n + 1* implicitly commits *n*, so *n* would be lost. Rewinding the partition makes *n* the next
record again, so later records of that partition are never processed (or committed) before it.

### Delivery semantics

At-least-once delivery from Kafka plus an idempotent consumer gives **effectively-once processing**:

* The publisher's idempotent producer (`enable.idempotence=true`, `acks=all`) prevents duplicates and reordering
  caused by its own retries inside Kafka.
* The consumer commits after the database work, so a crash can only cause redelivery, never loss.
* Redelivered messages carry the same `MessageId`, and the `UQ_Messages_MessageId` constraint turns them into
  no-ops. The constraint, not an application check, is the final safeguard, so it also holds for two instances
  processing the same message concurrently.
* With an `Idempotency-Key` the `MessageId` is a name-based UUID (v5) of sender + key. A client that retries
  after a 503 (where the first attempt may in fact have reached Kafka) produces the same `MessageId`, so the
  consumer stores only one row. This also holds after a publisher restart, when the in-memory key cache is empty.

Kafka transactions (exactly-once semantics) are not used: they cover writes *within Kafka* (consume-transform-produce)
and cannot make a SQL Server insert and a Kafka offset commit atomic.

## Topics, partitions, keys and consumer groups

* `messages` - 3 partitions, replication factor 1 (single local broker), `retention.ms` = 7 days, created by the
  publisher at startup (`auto.create.topics.enable=false` on the broker, so the configured settings are what is used).
* Key = `sender`: all messages of a sender go to the same partition and are therefore processed in order.
  Different senders are spread over the partitions. A sender that produces most of the traffic would make its
  partition "hot"; keying by `messageId` would spread load evenly but give up per-sender ordering.
* Consumer group `messages-consumer`: each partition is owned by exactly one instance. Up to 3 instances share the
  work; a 4th instance would be idle. When an instance stops, its partitions move to the remaining ones (rebalance).
* `messages.dlt` - 1 partition, retention 14 days, created by the consumer. Records keep the original key, value
  and headers and add `dlt-reason`, `dlt-exception-type`, `dlt-original-topic`, `dlt-original-partition`,
  `dlt-original-offset`, `dlt-original-timestamp-utc`, `dlt-consumer-group` and `dlt-failed-at-utc`, so they can
  be replayed after a fix.

## Database

`dbo.Messages` (see [database/CreateMessagesTable.sql](../database/CreateMessagesTable.sql)):

| Column | Type | Notes |
|---|---|---|
| `Id` | `BIGINT IDENTITY` | Clustered primary key (insert order) |
| `MessageId` | `UNIQUEIDENTIFIER` | `UQ_Messages_MessageId`: the idempotency key |
| `Content` | `NVARCHAR(4000)` | Not blank (CHECK); the API limit is the same 4000 |
| `Sender` | `NVARCHAR(100)` | Not blank (CHECK) |
| `CorrelationId` | `NVARCHAR(100) NULL` | From `X-Correlation-ID` |
| `KafkaTopic`, `KafkaPartition`, `KafkaOffset` | `NVARCHAR(249)`, `INT`, `BIGINT` | Traceability; non-negative (CHECK); indexed |
| `CreatedAtUtc` | `DATETIME2(7)` | Set by the publisher |
| `ConsumedAtUtc` | `DATETIME2(7)` | Set by the consumer; default `SYSUTCDATETIME()` |

The consumer connects with the `messaging_app` login, which can only `SELECT` and `INSERT` on `dbo.Messages`.

## Observability

* Structured logs (Serilog) to the console and, in Development, to `logs/*.log`. Each log entry carries
  `CorrelationId`; consumer entries also carry `KafkaTopic`, `KafkaPartition`, `KafkaOffset` and `MessageId`.
* The consumer logs rebalances (`Partitions assigned/revoked/lost`) and a periodic heartbeat with counters and
  the lag per partition (high watermark − committed offset).
* `GET /health` on the publisher reports whether Kafka is reachable and the topic exists.
