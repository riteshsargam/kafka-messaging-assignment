# Technical research: messaging, databases, caching and search

This document answers sections 3.1–3.6 of the assignment. Where a topic is part of this project, its section uses
the project's real configuration and the results of the documented test runs. Otherwise the topic is explained
generally, with an example of how it would apply here. A shorter overview of the same concepts is in
[Concepts.md](Concepts.md).

| Topic | In this project? | Where |
|---|---|---|
| Kafka | Yes, the whole message flow | Publisher API, consumer worker, [docker-compose.yml](../docker-compose.yml), [Architecture.md](Architecture.md) |
| RabbitMQ | No | Explained generally; [3.1](#31-kafka-vs-rabbitmq) shows how this project's consumer would look with RabbitMQ |
| SQL and SQL Server | Yes | `dbo.Messages` in [CreateMessagesTable.sql](../database/CreateMessagesTable.sql); EF Core in [MessageRepository.cs](../src/Messaging.Consumer.Worker/Persistence/MessageRepository.cs) |
| MySQL, PostgreSQL, NoSQL | No | Explained generally; [3.2](#32-database-fundamentals) and [3.3](#33-database-selection) show what this project's table would look like in each |
| Redis | No. The publisher's `HybridCache` is in-memory and could use Redis as a second level | [3.4](#34-redis) |
| Elasticsearch | No. It is designed as an optional extension | [3.5](#35-elasticsearch), and section 8 of [Concepts.md](Concepts.md) |

## Contents

* [3.1 Kafka vs RabbitMQ](#31-kafka-vs-rabbitmq)
* [3.2 Database fundamentals](#32-database-fundamentals)
* [3.3 Database selection](#33-database-selection)
* [3.4 Redis](#34-redis)
* [3.5 Elasticsearch](#35-elasticsearch)
* [3.6 Redis vs Elasticsearch](#36-redis-vs-elasticsearch)
* [Technical decisions in this project](#technical-decisions-in-this-project)
* [Sources](#sources)

---

## 3.1 Kafka vs RabbitMQ

### What are Kafka and RabbitMQ?

**Apache Kafka** is a distributed event-streaming platform. It writes messages (records) to an append-only log on
disk. The log is split into partitions and replicated across servers. Records stay for a configured time (7 days
by default) whether or not anyone has read them, and each consumer reads at its own pace and can read again.
LinkedIn built Kafka to move activity data between systems, open-sourced it in 2011, and it has been an Apache
top-level project since 2012.

**RabbitMQ** is a general-purpose message broker, written in Erlang and first released in 2007. It was built around
the AMQP 0-9-1 protocol and also supports AMQP 1.0, MQTT and STOMP. Producers send messages to *exchanges*, which
route copies into *queues*. Consumers take messages from a queue and *acknowledge* them, and an acknowledged message
is deleted.

A way to picture the difference:

* **Kafka is like a CCTV recording.** Everything is kept for a week, and security, the store manager and the
  insurer can each watch independently, rewind and replay.
* **RabbitMQ is like a post office.** Each letter is sorted into the right mailbox and delivered. Once the
  recipient signs for it, the post office no longer has it.

### Why do we need message brokers?

Take checkout in an online shop. Without a broker, the order service calls payment, inventory, email, loyalty and
analytics over HTTP:

* **Latency adds up:** five calls of 100 ms make every checkout take half a second.
* **Failures multiply:** if each service is up 99.9% of the time, a chain of five is up about 99.5% (0.999⁵).
  That is roughly 3.6 hours of failed checkouts a month.
* **Spikes hit everything:** a sale at 12:00 overloads every downstream service at once.
* **Each new receiver changes the caller:** adding a fraud check means changing and redeploying the order service.

With a broker, the order service saves the order and publishes one `OrderPlaced` event, and each service consumes
it independently. If the email service is down, emails are delayed, but checkout still works.

| What a broker gives you | Example |
|---|---|
| Decoupling: the producer doesn't know its consumers | A fraud service subscribes without any change to the order service |
| Temporal decoupling: consumers may be down | Messages wait until the consumer is back |
| Load levelling | 10,000 orders arrive in one minute; workers process them at their own pace |
| Fan-out | One event feeds payment, shipping, email and analytics |
| Horizontal scaling | Add worker instances when the backlog grows |
| Reliability | Persistence, acknowledgements, retries, dead-lettering |

There are costs too:

* Data is only eventually consistent.
* Consumers must handle duplicate deliveries.
* There is one more system to run.
* Tracing a request across services needs correlation IDs.

**In this project** (results from [evidence/E2E-Scenarios.md](evidence/E2E-Scenarios.md)):

* The API returns `202 Accepted` as soon as Kafka has the message, and the consumer writes to SQL Server afterwards.
* With SQL Server stopped (scenario CON-06), the API kept answering 202 for 3 messages. The consumer's lag rose to 3,
  and all 3 rows appeared after SQL Server restarted.
* With the consumer stopped (scenario CON-09), 3 messages waited in Kafka and were stored when it started again.
* The `X-Correlation-ID` header travels from the HTTP request through a Kafka header into the database row and both
  application logs.

### Architecture and working mechanism

**Kafka**

```text
Producer -- key "order-service" -->  topic "messages" (3 partitions, spread over the brokers)
            hash(key) % 3 = 1         P0 [0][1][2][3]         --> consumer instance A ┐
                                      P1 [0][1][2][3][4][5]   --> consumer instance A ├ group "messages-consumer"
                                      P2 [0][1][2]            --> consumer instance B ┘
                                      Each partition has a leader and follower replicas on other brokers.
                                      Any other consumer group reads the same log independently.
```

1. The **producer** serializes the key, value and headers. It picks the partition from a hash of the key, so records
   with the same key go to the same partition and keep their order. It batches records and sends each batch to that
   partition's leader.
2. The **leader** appends the batch to the partition's log files, and the followers copy it. With `acks=all`, the
   leader confirms only once every in-sync replica has the batch.
3. **Consumers pull** batches, starting from their current position. The broker keeps no per-message delivery
   state, only each group's committed offset, which it stores in the internal `__consumer_offsets` topic.
4. **Retention** deletes old log segments after a time or size limit. Alternatively, **compaction** keeps only the
   latest record per key. Neither depends on whether anyone read the data.
5. A **KRaft controller quorum** manages the metadata (topics, partition leaders). ZooKeeper is no longer needed;
   it was removed in Kafka 4.0.

Kafka is fast for several reasons:

* It writes to disk sequentially.
* It batches and compresses records.
* It relies on the operating system's page cache.
* It sends data to consumers with zero-copy transfer.
* It doesn't track individual deliveries.

**RabbitMQ**

```text
Publisher -- routing key "order.created.in" --> exchange "orders" (type: topic)
                 ├─ binding "order.created.*" --> queue "email-notifications" --> email workers
                 ├─ binding "order.#"         --> queue "fraud-check"         --> fraud worker
                 └─ binding "order.*.in"      --> queue "india-gst-invoices"  --> invoice worker
```

1. A client opens one TCP **connection** and lightweight **channels** inside it. **Virtual hosts** keep
   applications apart.
2. The publisher sends a message to an **exchange**, never directly to a queue. The message carries a **routing key**
   and properties such as persistence, message ID, correlation ID, TTL and priority.
3. The exchange compares the routing key with its **bindings** and puts a copy into every matching queue. If nothing
   matches, the message is dropped, or returned to the publisher if it was sent with the `mandatory` flag.
4. The broker **pushes** messages to consumers, up to each consumer's **prefetch** limit, and tracks every delivery
   as unacknowledged.
5. An **ack** deletes the message. A **nack** or **reject** requeues it or sends it to a dead-letter exchange. If a
   consumer's connection drops, its unacknowledged messages are redelivered to another consumer and flagged as
   redelivered.
6. There are three **queue types**:
   * **Classic:** a queue on one node.
   * **Quorum:** replicated with the Raft protocol; the choice when durability matters.
   * **Stream:** an append-only log with retention that can be re-read; RabbitMQ's Kafka-like option.

RabbitMQ does more work per message (routing, delivery tracking, TTL, priority). That gives it more features but a
lower throughput ceiling than Kafka.

### Differences between Kafka and RabbitMQ

| Aspect | Kafka | RabbitMQ |
|---|---|---|
| Core model | Partitioned, replicated log | Queues, with routing through exchanges |
| After a message is consumed | Stays until retention removes it | Deleted when acknowledged (except in streams) |
| Who tracks progress | The consumer, as an offset per partition | The broker, per message |
| Delivery | Consumers pull | The broker pushes, up to a prefetch limit |
| Replay | Yes, by seeking or resetting offsets | No for queues; yes for streams |
| Ordering | Guaranteed per partition, so per key | Per queue; weakens with several consumers or requeues |
| Parallelism | At most one active consumer per partition in a group | Any number of competing consumers on one queue |
| Routing | Topic and key only | Direct, topic, fanout and headers exchanges with bindings |
| Fan-out | Every consumer group reads the same data, with no copies | Each subscribing queue gets its own copy |
| Per-message features | None: no priority, per-message TTL or delayed delivery | Priority, TTL, dead-letter exchanges, delays (with a plugin), request/reply |
| Throughput | Millions of messages per second per cluster are common | Thousands to tens of thousands per second per queue; scales with more queues |
| Exactly-once | Within Kafka (idempotent producer and transactions) | Not offered; at-least-once plus an idempotent consumer |
| Ecosystem | Kafka Connect, Kafka Streams, Schema Registry, Debezium (change data capture) | Plugins, Shovel and Federation, a management UI; MassTransit (.NET) and Celery (Python) run on it |
| Operations | More to plan: partitions, retention, rebalances | Quick to start; long queues put pressure on memory |

Throughput depends heavily on hardware, message size and settings, so treat these numbers as orders of magnitude.

### Message delivery and retention mechanisms

**Delivery guarantees**

| Guarantee | Kafka | RabbitMQ |
|---|---|---|
| At-most-once (may lose, never duplicates) | Commit the offset before processing, or use `acks=0` | `autoAck=true`: the message is gone as soon as it is delivered |
| At-least-once (never loses, may duplicate) | `acks=all` with retries; commit after processing | Publisher confirms, a durable (quorum) queue, persistent messages, manual ack after processing |
| Exactly-once | Only Kafka to Kafka: transactions with `read_committed` consumers | Not offered |

With either broker, "exactly once into a database" really means at-least-once delivery plus an idempotent
consumer: a unique key turns the second delivery into a no-op.

**What protects a message at each step**

| Step | Kafka | RabbitMQ |
|---|---|---|
| Producer to broker | Retries; the idempotent producer uses a producer ID and sequence numbers to stop duplicates and reordering. With `acks=all`, `min.insync.replicas=2` and replication factor 3, losing one broker loses no acknowledged message | Publisher confirms: the broker confirms once the message is stored, which for quorum queues means on a majority of nodes. Use `mandatory` or an alternate exchange for messages that match no binding |
| On the broker | Replication to follower brokers | Durable queue with persistent messages; quorum queues replicate with Raft |
| Broker to consumer | The consumer commits the offset after processing; after a crash it continues from the last commit | Manual ack after processing; unacknowledged messages are redelivered. Quorum queues can cap redeliveries (`delivery-limit`) and dead-letter poison messages |

**Retention**

| | Kafka | RabbitMQ |
|---|---|---|
| How long data stays | Set by `retention.ms` or `retention.bytes`, regardless of consumption; can be forever. Tiered storage moves old segments to object storage | Until acknowledged |
| Compaction | `cleanup.policy=compact` keeps the latest record per key, for example the current profile of each customer | Not applicable |
| Expiry | Whole segments only; no per-message TTL | Per-message or per-queue TTL (`x-message-ttl`), queue expiry, `x-max-length`. Expired or rejected messages can go to a dead-letter exchange |
| Re-reading | Any consumer group, from any offset or timestamp | Streams only (`x-max-age`, `x-max-length-bytes`) |

Why retention matters in practice: suppose a bug in a fraud-scoring service mis-scored transactions for two hours.

* **With Kafka:** deploy the fix and rewind only that service's consumer group. No other service is affected:

  ```text
  kafka-consumer-groups.sh --bootstrap-server kafka:9092 --group fraud-scoring --topic payments \
    --reset-offsets --to-datetime 2026-12-16T08:00:00.000 --execute
  ```

* **With a RabbitMQ queue:** those messages were deleted when they were acknowledged, so the producer has to send
  them again.

**In this project:**

| Setting | Value | Effect |
|---|---|---|
| `acks` and `enable.idempotence` | `all` and `true` | Producer retries can't lose, duplicate or reorder a message |
| `message.timeout.ms` | 10,000 | When Kafka is down, the API answers 503 after 10 s (10,014 ms in the E2E run) |
| `enable.auto.commit` and `enable.auto.offset.store` | both `false` | The code commits offsets, and only after the database work |
| `auto.offset.reset` | `earliest` | A new consumer group starts with the oldest retained record |
| Retention | 7 days for `messages`, 14 days for `messages.dlt` | The consumer can be offline for days without losing anything |

The commit, from [OffsetCommitter.cs](../src/Messaging.Consumer.Worker/Kafka/OffsetCommitter.cs). It runs only after
the row was stored, recognized as a duplicate, or moved to the dead-letter topic:

```csharp
// The committed offset is the next offset to read.
var next = new TopicPartitionOffset(result.TopicPartition, new Offset(result.Offset.Value + 1));
consumer.Commit([next]);
```

Suppose the consumer crashes after the INSERT but before the commit:

1. Kafka redelivers the record.
2. The `UQ_Messages_MessageId` constraint rejects the second insert.
3. The consumer logs "duplicate skipped" and commits.

The E2E run tested this twice:

* **Process killed during a burst (INT-13):** the consumer was killed with `Stop-Process -Force` while 500 messages
  were arriving. After the restart the table had 532 rows with 532 distinct message IDs. The one message that had
  been stored but not yet committed when the process died was redelivered and logged as a duplicate. Where the kill
  lands is random, so other runs may have no redelivery at all.
* **Full reprocessing (INT-10):** the consumer group was reset to the earliest offset, so all 565 records in the
  topic were consumed again (they include 2 poison messages and a deliberate duplicate). The restarted consumer's
  heartbeat counted 563 duplicates skipped, 2 poison messages dead-lettered again and 0 rows stored. The table had
  562 rows before and after.

### Topics, partitions, offsets and consumer groups in Kafka

* **Topic:** a named stream of records for one kind of event, such as `messages` here, or `orders` and `payments`
  elsewhere.
* **Partition:** a topic is split into partitions. Each partition is an ordered log of its own and the unit of
  parallelism. The key decides the partition, so records with the same key stay in order.
  * This project keys by `sender`. In the [screenshot walkthrough](evidence/Screenshots.md), both `order-service`
    messages landed on partition 1.
  * A bank would key by account number, so a deposit is always processed before the withdrawal that follows it.
* **Offset:** the position of a record in its partition (0, 1, 2 …). A consumer group commits the *next* offset it
  will read. **Lag** is the log-end offset minus the committed offset. This output is from the E2E run (CON-09), with
  the consumer stopped and three new messages sent:

  ```text
  PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG
  0          8               8               0
  1          23              23              0
  2          1               4               3      <- three messages waiting
  ```

  After the restart, all three messages were stored and the lag returned to 0. The project also stores each record's
  partition and offset in `dbo.Messages`, so every row can be traced back to its Kafka record.
* **Consumer group:** instances that share a `group.id` split the partitions between them, and each partition
  belongs to one instance at a time.
  * When a second instance joined in the E2E run (CON-19), the first kept partitions 0 and 1 and the second got
    partition 2. When the second stopped, the first took over all three. That reshuffle is a **rebalance**.
  * A fourth instance would sit idle, because there are only three partitions.
  * A *different* group, such as the planned `messages-search-indexer`, receives every record independently.
* **Choosing the partition count:** choose it for the parallelism you expect to need. You can add partitions later
  but never remove them. Adding them changes which partition a key maps to, so per-key ordering is briefly broken.

### Exchanges, queues, bindings and acknowledgements in RabbitMQ

**Exchanges** route messages; they don't store them.

| Type | Routing rule | Example |
|---|---|---|
| Direct | The routing key equals the binding key | Exchange `payments`, key `refund`, delivers to queue `refunds` |
| Topic | Pattern match on dot-separated words: `*` is exactly one word, `#` is zero or more | `order.created.in` matches `order.created.*`, `order.#` and `order.*.in` |
| Fanout | Every bound queue gets a copy; the key is ignored | Tell all 20 web servers to clear an in-memory cache |
| Headers | Matches header values (`x-match: all` or `any`) | Route `format=pdf, type=invoice` to a printing queue |
| Default | A nameless direct exchange where the routing key is the queue name | Quick point-to-point sends |

**Queues** hold messages until a consumer acknowledges them.

* **Declaration options:** durable or transient, exclusive (one connection only), auto-delete.
* **Arguments:** for example `x-queue-type=quorum`, `x-dead-letter-exchange`, `x-message-ttl`, `x-max-length` and
  `x-max-priority`.

**Bindings** are the rules that connect an exchange to a queue, using a key or a pattern. Routing changes without
touching any producer: binding a new `loyalty-points` queue to `order.created.*` is enough to start awarding points.

**Acknowledgements and flow control**

* **Manual ack** after the work is done. `BasicAck` deletes the message; `multiple: true` acknowledges every
  delivery up to that one.
* **`BasicNack` / `BasicReject`:** `requeue: true` puts the message back in the queue. `requeue: false` discards it,
  or dead-letters it if the queue has a dead-letter exchange.
* **Auto-ack:** the message is deleted when it is delivered, which gives at-most-once delivery.
* **Prefetch (`BasicQos`):** limits how many unacknowledged messages one consumer holds, so a slow worker doesn't
  hoard work.
* **Publisher confirms:** the broker's acknowledgement back to the publisher.
* **Retry with a delay:** nack the message to a dead-letter exchange that routes to a "wait" queue with a TTL, for
  example 60 s. When the TTL expires, the message is dead-lettered back to the main exchange. This is the classic
  retry-with-backoff pattern.

A sketch with RabbitMQ.Client 7.x:

```csharp
var factory = new ConnectionFactory { HostName = "localhost" };
await using var connection = await factory.CreateConnectionAsync();
await using var channel = await connection.CreateChannelAsync();

// Topology: a topic exchange, and a quorum queue with a dead-letter exchange
await channel.ExchangeDeclareAsync("orders", ExchangeType.Topic, durable: true);
await channel.ExchangeDeclareAsync("orders.dlx", ExchangeType.Fanout, durable: true);
await channel.QueueDeclareAsync("email-notifications", durable: true, exclusive: false, autoDelete: false,
    arguments: new Dictionary<string, object?> { ["x-queue-type"] = "quorum", ["x-dead-letter-exchange"] = "orders.dlx" });
await channel.QueueBindAsync("email-notifications", "orders", routingKey: "order.created.*");

// Publish a persistent message with IDs for idempotency and tracing
var props = new BasicProperties { Persistent = true, MessageId = messageId, CorrelationId = correlationId, ContentType = "application/json" };
await channel.BasicPublishAsync("orders", "order.created.in", mandatory: true, basicProperties: props, body: body);

// Consume with manual acknowledgements
await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: 20, global: false);
var consumer = new AsyncEventingBasicConsumer(channel);
consumer.ReceivedAsync += async (_, ea) =>
{
    try
    {
        await SendEmailAsync(ea.Body);
        await channel.BasicAckAsync(ea.DeliveryTag, multiple: false);                    // done: the broker deletes it
    }
    catch (InvalidMessageException)
    {
        await channel.BasicNackAsync(ea.DeliveryTag, multiple: false, requeue: false);   // poison: goes to orders.dlx
    }
    // A transient error (mail server down) would go to a delay queue with a TTL instead.
};
await channel.BasicConsumeAsync("email-notifications", autoAck: false, consumer: consumer);
```

How this project's consumer decisions map to RabbitMQ:

| Outcome | This project (Kafka) | RabbitMQ equivalent |
|---|---|---|
| Stored | Commit offset + 1 | `BasicAck` |
| Duplicate (`MessageId` already stored) | Log "duplicate skipped", then commit | `BasicAck` |
| Invalid message | Publish to `messages.dlt`, then commit | `BasicNack(requeue: false)` to a dead-letter exchange |
| Transient failure (SQL Server down) | `Seek` back to the record, back off, don't commit | Don't ack; retry through a delay queue, or nack with requeue |
| Consumer crash | Redelivery from the last committed offset | Unacknowledged messages are redelivered |
| Ordering | Per sender, through the key | Per queue only; strict order needs the single-active-consumer feature |

### Advantages and disadvantages

**Kafka**

| Advantages | Disadvantages |
|---|---|
| Very high throughput; scales by adding partitions and brokers | More to plan and operate: partition counts, retention, rebalances, lag monitoring |
| Durable, replayable history: new services can backfill, and fixed bugs can be reprocessed | No routing rules, priorities, per-message TTL or delayed delivery |
| Many independent consumer groups read the same data without copies | Parallelism is capped by the partition count |
| Ordering per key | One slow or poison message blocks its partition, which is why this project needs a dead-letter topic and `Seek` logic |
| Exactly-once within Kafka; strong ecosystem (Connect, Streams, change data capture) | Consumers must manage offsets and duplicates; overkill for small workloads |

**RabbitMQ**

| Advantages | Disadvantages |
|---|---|
| Flexible routing; per-message TTL, priorities, dead-letter exchanges, delays, request/reply | No replay from normal queues: an acknowledged message is gone (streams help) |
| Any number of competing consumers; per-message acks suit job processing | Lower throughput ceiling; long backlogs put pressure on memory and trigger flow control |
| Low latency for individual messages; several protocols, including MQTT for devices | Weak ordering with several consumers or requeues |
| Easy to start; good management UI; mature .NET libraries (MassTransit, NServiceBus) | Fan-out means a copy in every subscribing queue |

### When should we use Kafka over RabbitMQ, and vice versa?

| Scenario | Choice | Why |
|---|---|---|
| Clickstream or device telemetry at 100,000 events/s | Kafka | Throughput; analytics and recommendations each read the same stream |
| `OrderPlaced` consumed by payment, shipping, email, analytics and a search indexer | Kafka | Consumer groups fan out without copies; a service added later can replay history |
| Database change capture into a data lake or search index | Kafka | Debezium and Kafka Connect, ordered per row key |
| Event sourcing or an audit trail | Kafka | Long or unlimited retention; compaction |
| Background jobs: thumbnails, PDFs, sending emails | RabbitMQ | A work queue with per-job acks; workers scale freely |
| OTP messages must overtake marketing messages | RabbitMQ | Priority queues, or separate queues |
| Retry after 1, 5 and 30 minutes | RabbitMQ | TTL plus dead-letter exchanges give delays without blocking anything; Kafka needs extra retry topics |
| Request/reply between services, such as a price quote | RabbitMQ | `reply-to` and `correlation-id` are built in (plain HTTP or gRPC is often simpler) |
| A small app with a few hundred messages a minute and a small team | RabbitMQ, or a managed service | Simpler to run; Kafka's strengths aren't needed |

**Rules of thumb:**

* If the messages are a *history* that several systems need to read, keep or replay, use Kafka.
* If they are *tasks* to do once and forget, use RabbitMQ.

Many companies use both. Kafka is the event backbone, and RabbitMQ hands individual jobs to workers. For example, a
notification service reads `OrderPlaced` from Kafka and puts one "send email" job per recipient into RabbitMQ, where
priorities and delayed retries are easy. Kafka 4.x also adds *share groups* (KIP-932, "Queues for Kafka"), which
let several consumers share one partition with per-message acknowledgements. Check how mature it is in your Kafka
version before relying on it.

**Why this project uses Kafka**, beyond the assignment requiring it:

* **Replay:** resetting the group to the earliest offset reprocessed everything without creating new rows (INT-10),
  which isn't possible with a normal RabbitMQ queue.
* **Ordering:** messages from one sender stay in order through the key.
* **Scale-out:** two instances split the three partitions (CON-19).
* **Future consumers:** the planned search indexer is just another consumer group on the same topic, with no change
  to the publisher.
* **Retention:** a consumer can be offline for days.

RabbitMQ would fit better if the consumer had to send one SMS per message, with retries after 1, 5 and 30 minutes,
and OTP messages had to overtake marketing ones.

### Real-world use cases

| Organization or domain | Broker | Use |
|---|---|---|
| LinkedIn | Kafka | Built it for activity tracking and metrics; reports trillions of messages per day |
| Netflix | Kafka | Its data pipeline for viewing events and logs |
| Uber | Kafka | Trip and driver-location events, pricing data, logs |
| Card payments (general) | Kafka | Each card transaction is streamed to fraud scoring within milliseconds, then to notifications and the ledger |
| .NET and Python job systems (MassTransit, Celery) | RabbitMQ | Background jobs: emails, report generation, image processing |
| Warehouse fulfilment (general) | RabbitMQ | Picking tasks routed to regional queues through topic exchanges |
| Smart meters, connected vehicles (general) | RabbitMQ (MQTT), then Kafka | Devices publish over MQTT; the data is bridged to Kafka for analytics |

---

## 3.2 Database fundamentals

### SQL the language vs database management systems

**SQL** is a declarative language, standardized by ANSI/ISO (first in 1986, most recently SQL:2023). You describe
*what* you want and the database decides *how* to get it. It has four parts:

| Part | Statements | Example from this project |
|---|---|---|
| DDL (definition) | `CREATE`, `ALTER`, `DROP` | `CREATE TABLE dbo.Messages (…)` |
| DML (manipulation) | `SELECT`, `INSERT`, `UPDATE`, `DELETE`, `MERGE` | The consumer's `INSERT` of each message |
| DCL (control) | `GRANT`, `REVOKE` | `GRANT SELECT, INSERT ON dbo.Messages TO messaging_app` (the least-privilege login) |
| TCL (transactions) | `BEGIN TRANSACTION`, `COMMIT`, `ROLLBACK` | The bank transfer in the ACID section below |

A **database management system (DBMS)** is the software that stores data and runs SQL. It manages:

* files, memory and indexes
* the query optimizer
* locks and concurrency
* logging and crash recovery
* replication, security and backups

SQL Server, MySQL, PostgreSQL and Oracle are relational DBMSs (RDBMSs). Each implements the standard plus its own
dialect, such as T-SQL in SQL Server or PL/pgSQL for PostgreSQL procedures. So knowing SQL transfers between them,
but scripts usually need small changes. Using this project's table as the example:

| Task | SQL Server (T-SQL) | PostgreSQL | MySQL |
|---|---|---|---|
| Auto-increment key | `BIGINT IDENTITY(1,1)` | `bigint GENERATED ALWAYS AS IDENTITY` | `BIGINT AUTO_INCREMENT` |
| GUID column | `UNIQUEIDENTIFIER` | `uuid` | No native type: `BINARY(16)` with `UUID_TO_BIN()` |
| Unicode text | `NVARCHAR(4000)` | `varchar(4000)` or `text` (UTF-8 database) | `VARCHAR(4000)` with the `utf8mb4` character set |
| Current UTC time | `SYSUTCDATETIME()` | `now()` into a `timestamptz` column | `UTC_TIMESTAMP(6)` |
| Latest 10 rows | `SELECT TOP (10) … ORDER BY Id DESC` | `… ORDER BY id DESC LIMIT 10` | `… ORDER BY id DESC LIMIT 10` |
| Insert unless the `MessageId` exists | Insert, and treat error 2627/2601 as a duplicate (what [MessageRepository.cs](../src/Messaging.Consumer.Worker/Persistence/MessageRepository.cs) does) | `INSERT … ON CONFLICT (message_id) DO NOTHING` | `INSERT … ON DUPLICATE KEY UPDATE id = id` |
| Unique-violation error code | 2627 or 2601 | SQLSTATE 23505 | 1062 |

MySQL's `INSERT IGNORE` also skips duplicates, but it silently turns other errors into warnings too, so the explicit
form is safer.

### The technologies

**Microsoft SQL Server** is Microsoft's commercial RDBMS (since 1989), using T-SQL.

* **Where it runs:** Windows, Linux (since 2017), containers (this project uses SQL Server 2022 Developer edition
  in Docker) and Azure SQL in the cloud.
* **Strengths:**
  * Enterprise features in one product: Always On availability groups, columnstore indexes for analytics,
    in-memory OLTP, temporal tables that keep row history automatically, Always Encrypted, row-level security, and
    Query Store for spotting plan regressions.
  * Strong tooling: SSMS and the VS Code MSSQL extension.
  * The Microsoft BI stack: SSIS, SSRS, SSAS and Power BI.
  * First-class .NET and EF Core support.
* **Editions:** Express (free, 10 GB per database), Developer (free, non-production only), Standard and Enterprise
  (licensed).

**MySQL** is the most widely deployed open-source RDBMS (since 1995; owned by Oracle since 2010; GPL or commercial
licence; MariaDB is a community fork).

* Its default InnoDB engine provides ACID transactions, row-level locking and a clustered primary key.
* **Strengths:** simple, fast for read-heavy web workloads, easy replication, and available on every hosting
  provider and cloud.
* It is proven at web scale with sharding; YouTube built Vitess to shard MySQL.

**PostgreSQL** is an open-source object-relational database. It grew out of Berkeley's POSTGRES project (1986) and
has a permissive licence.

* Strong standards compliance and data integrity.
* MVCC (multiversion concurrency control): readers never block writers.
* DDL runs inside transactions.
* Rich types (JSONB, arrays, ranges, enums) and index types (B-tree, GIN, GiST, BRIN).
* **Extensions** add whole capabilities: PostGIS (geospatial), pgvector (AI embeddings), TimescaleDB (time series),
  Citus (distributed tables).

**NoSQL** ("not only SQL") covers databases that drop the table-and-row model, usually to scale out more easily or
to fit a particular shape of data:

| Family | Examples | Data model | Typical use |
|---|---|---|---|
| Document | MongoDB, Couchbase, Azure Cosmos DB | JSON-like documents | Product catalogs, content, user profiles |
| Key-value | Redis, Amazon DynamoDB | A value looked up by its key | Sessions, carts, caching |
| Wide-column | Cassandra, ScyllaDB, HBase | Rows grouped by a partition key and sorted by clustering columns | Huge, write-heavy, time-ordered data (chat messages, events) |
| Graph | Neo4j, Amazon Neptune | Nodes and relationships | Fraud rings, recommendations, social graphs |
| Time series, search | InfluxDB, Elasticsearch | Time-stamped points; indexed documents | Metrics, logs, search |

### Difference between relational and non-relational databases

| | Relational (SQL Server, MySQL, PostgreSQL) | Non-relational (MongoDB, Cassandra, Redis …) |
|---|---|---|
| Data model | Tables of rows and columns | Documents, key-value pairs, wide rows, graphs |
| Schema | Fixed and enforced by the database (schema-on-write) | Flexible; the application defines it (schema-on-read) |
| Relationships | Foreign keys and joins | Related data is embedded, or referenced and resolved by the application |
| Transactions | Multi-row, multi-table ACID by default | Usually atomic per item or document; multi-item transactions where supported, at a cost |
| Consistency | Strong | Often tunable or eventual |
| Scaling | Mainly vertical, plus read replicas; sharding takes extra work | Horizontal by design |
| Queries | Ad hoc SQL over any combination of columns | Fast for the access patterns it was designed for; other queries are slow or impossible |
| Best for | Data with relationships and rules: money, orders, inventory | Huge volume, flexible shape, simple access patterns |

The same order, modelled both ways. Relational: three tables, each fact stored once.

```text
Customers  (Id, Name, City)
Orders     (Id, CustomerId -> Customers, PlacedAtUtc, Status)
OrderLines (OrderId -> Orders, LineNo, ProductId -> Products, Quantity, UnitPrice)
```

Document (MongoDB): one document holds the whole order.

```json
{
  "_id": "ORD-1001",
  "customer": { "id": 42, "name": "Asha", "city": "Pune" },
  "placedAtUtc": "2026-12-16T09:41:56Z",
  "status": "Placed",
  "lines": [ { "productId": "P-7", "name": "Running shoes", "qty": 1, "unitPrice": 2999 } ]
}
```

The document is read in one lookup and maps directly to the C# object, but the customer's details are copied into
every order.

* **For an order, the copy is useful:** it is a snapshot of what was true at the time of purchase.
* **For shared data that changes, copies drift apart:** a product's current price or a customer's profile address
  is safer in normalized tables.

### Data storage and structure

* **Relational row stores:**
  * **Pages:** rows are stored in fixed-size pages (8 KB in SQL Server and PostgreSQL, 16 KB in MySQL InnoDB), and
    indexes are B+trees.
  * **Clustered vs heap:** in SQL Server and InnoDB the table itself can be a clustered index, with rows physically
    ordered by the key. PostgreSQL stores rows in an unordered heap and keeps indexes separately.
  * **Write-ahead log:** every change is written to a log first (SQL Server's transaction log, PostgreSQL's WAL,
    InnoDB's redo log). The log provides durability, crash recovery and replication.
  * **Concurrency:** PostgreSQL keeps old row versions in the table and cleans them up with VACUUM. InnoDB keeps them
    in undo logs. SQL Server uses locks, or row versions in tempdb when snapshot isolation is on.
* **Column stores** (SQL Server columnstore indexes, ClickHouse) store and compress each column separately. That
  suits analytics that scan a few columns across millions of rows.
* **NoSQL:**
  * **MongoDB** stores BSON documents (at most 16 MB each) in B-trees, using the WiredTiger engine.
  * **Cassandra** uses an LSM tree. Writes go to a commit log and an in-memory table, which is flushed to immutable
    files (SSTables) and compacted later. Writes are very fast, but a read may have to check several files.
  * **Redis** keeps everything in memory in hash tables, optionally snapshotting to disk.
  * **Graph databases** store direct links between related nodes.

**In this project:**

* **Clustered key:** `dbo.Messages` is clustered on a `BIGINT IDENTITY` key, so new rows always append at the end of
  the B-tree. The random `MessageId` GUID has its own unique non-clustered index. As the clustered key, it would
  insert rows at random positions, splitting pages and fragmenting the table.
* **Text:** `NVARCHAR` columns store any Unicode text; the sample requests include Hindi text and an emoji.
* **Times:** stored as `DATETIME2(7)` in UTC.
* **Indexes:** two non-clustered indexes support time-based queries (`CreatedAtUtc`) and tracing a Kafka record back
  to its row (`KafkaTopic, KafkaPartition, KafkaOffset`).

### Schema management

* **Schema-on-write (relational):** the structure is defined first, and the database rejects data that doesn't fit
  (wrong type, NULL, broken constraint). Data quality is guaranteed, but every change needs a migration.
* **Schema-on-read (NoSQL, data lakes):** store the data first and interpret it when reading. Changes are quick, but
  the schema still exists, in the application code, and documents of different versions accumulate. MongoDB can
  validate documents with a `$jsonSchema` validator, and a version field in each document is common.
* **Migration tools:** EF Core migrations, DbUp, Flyway, Liquibase, and SQL Server database projects (DACPAC).
  Scripts should be versioned and repeatable.
* **Zero-downtime changes ("expand and contract"):** to rename `Sender` to `SenderId`, roll it out in steps:
  1. Add the new column, nullable.
  2. Write to both columns.
  3. Backfill the old rows.
  4. Switch reads to the new column.
  5. Drop the old column in a later release.

  Each step works with the code running both before and after it.
* **DDL differences that catch people out:**
  * PostgreSQL runs DDL inside transactions, so a failed migration rolls back completely. SQL Server supports this
    for most DDL.
  * MySQL commits implicitly at every DDL statement, so a failed multi-step migration can be left half applied.
  * Adding a column with a default value is instant in PostgreSQL 11 and later, and a metadata-only change in SQL
    Server Enterprise edition.

**In this project:**

* **Scripts own the schema:** every object is created `IF NOT EXISTS`, and the `db-init` container runs the scripts
  on every `docker compose up`.
* **No migrations:** EF Core only maps to the table.
* **Sizes match the contract:** column sizes equal the message contract's limits (4000/100/100), so the API can't
  accept a message the table can't store.
* **Events have a schema too:** each Kafka message carries a `schemaVersion`, and the consumer dead-letters versions
  it doesn't understand. In larger systems, a schema registry does this job.

### ACID properties and transactions

A transaction is a group of operations that succeed or fail together. For example, a bank transfer in T-SQL:

```sql
SET XACT_ABORT ON;   -- any error rolls back the whole transaction
BEGIN TRANSACTION;
    UPDATE dbo.Accounts SET Balance = Balance - 500 WHERE AccountNo = 'A-100' AND Balance >= 500;
    IF @@ROWCOUNT = 0 THROW 50001, 'Insufficient funds or unknown account.', 1;

    UPDATE dbo.Accounts SET Balance = Balance + 500 WHERE AccountNo = 'B-200';
    IF @@ROWCOUNT = 0 THROW 50002, 'Unknown target account.', 1;

    INSERT INTO dbo.LedgerEntries (FromAccount, ToAccount, Amount, CreatedAtUtc)
    VALUES ('A-100', 'B-200', 500, SYSUTCDATETIME());
COMMIT TRANSACTION;
```

| Property | Meaning | In the transfer |
|---|---|---|
| Atomicity | All or nothing | If the server crashes after the first UPDATE, recovery undoes it, so no money disappears |
| Consistency | Every rule holds before and after | `CHECK (Balance >= 0)` and the foreign keys can never be broken, whatever the code does |
| Isolation | Concurrent transactions don't see each other's partial work | Two simultaneous withdrawals of 500 from a balance of 500 can't both succeed |
| Durability | Committed means stored | Once COMMIT returns, the change is in the log on disk and survives a power cut |

**Isolation levels** trade correctness for concurrency:

| Level | Prevents | Default in |
|---|---|---|
| Read uncommitted | Nothing; dirty reads are possible | — |
| Read committed | Dirty reads | SQL Server (Azure SQL uses row versioning), PostgreSQL, Oracle |
| Repeatable read | Dirty and non-repeatable reads; PostgreSQL's snapshot-based version also prevents phantom rows | MySQL InnoDB |
| Snapshot (SQL Server) | Reads see one consistent snapshot; conflicting writes fail | — |
| Serializable | Every anomaly: the result is as if transactions ran one at a time | — |

**Transactions in NoSQL:**

* **MongoDB:** a change to one document is always atomic. Multi-document transactions exist (since versions 4.0 and
  4.2) but cost performance.
* **Cassandra:** offers "lightweight transactions" (`IF NOT EXISTS`) within one partition only.
* **DynamoDB:** a transaction can cover up to 100 items.
* **Many NoSQL systems follow BASE** (basically available, soft state, eventually consistent). During a network
  partition they stay available and reconcile afterwards, the trade-off described by the CAP theorem.

**In this project:**

* **One row, one transaction:** each message is a single-row INSERT that runs as one transaction, so the row is
  stored completely or not at all.
* **Concurrent duplicates:** the unique constraint is checked inside that transaction. If two consumers insert the
  same `MessageId` at the same moment, one succeeds, the other gets error 2627/2601, and the repository reports it as
  a duplicate.
* **No transaction across Kafka and SQL Server, on purpose:** they are separate systems, and Kafka transactions only
  cover writes within Kafka. The project combines at-least-once delivery with an idempotent insert instead.
* **Alternatives:** store the offset in the same SQL transaction as the row and seek to it at startup. On the
  producing side, use the transactional outbox pattern.

### Scalability and performance considerations

* **Vertical scaling** (a bigger server) is the simplest option and goes surprisingly far for relational databases.
  **Horizontal scaling** (more servers) is needed beyond that.
* **Read replicas** spread the read load (SQL Server Always On readable secondaries, PostgreSQL and MySQL replicas).
  * **The catch:** replication lag means a user may not see their own update for a moment ("I changed my address,
    but the page shows the old one").
  * **The fix:** send read-your-own-writes paths to the primary.
* **Partitioning** splits a large table inside one server, for example `Messages` by month, so archiving a month
  becomes a metadata operation.
* **Sharding** splits data across servers by a shard key (Vitess for MySQL, Citus for PostgreSQL; built into MongoDB
  and Cassandra). The shard key has the same pitfall as a Kafka key: one very busy customer can make one shard "hot".
* **Performance levers:**
  * Choose indexes deliberately: each one speeds reads but slows writes. Use covering indexes where they help.
  * Read execution plans.
  * Avoid `SELECT *` and ORM N+1 queries.
  * Batch writes.
  * Pool connections. ADO.NET pools them automatically; PostgreSQL uses one process per connection, so a pooler such
    as PgBouncer is common.
  * Cache hot reads in Redis.
  * Archive old data.
* **NoSQL** scales out easily, but only for the queries it was designed for. A query that doesn't include the
  partition key may have to ask every node.

**In this project:**

* **Measured rate:** one consumer instance stored 1,000 messages in 6.5 s, about 150 messages per second (NFT-02 in
  [TestCases.md](TestCases.md)), because each message costs one INSERT and one synchronous offset commit.
* **More instances:** run up to 3, one per partition, and add partitions to go further.
* **Batching:** insert, say, 100 rows per `SaveChanges` and commit offsets once per batch. A crash would then replay
  up to 100 messages, which the unique constraint turns into duplicates, so correctness doesn't change.
* **Fast recovery:** the consumer forces `PoolBlockingPeriod=NeverBlock` on its connection string (in
  [ConsumerServiceCollectionExtensions.cs](../src/Messaging.Consumer.Worker/Extensions/ConsumerServiceCollectionExtensions.cs)),
  so it reconnects as soon as the database is back instead of waiting out SqlClient's blocking period.

### Advantages and disadvantages

| | Advantages | Disadvantages |
|---|---|---|
| SQL as an approach | Declarative, standard, powerful ad hoc queries and joins; integrity in the database | A rigid schema; scaling writes beyond one server is hard |
| SQL Server | Enterprise features in one product; strong tooling; best .NET, EF Core and Azure integration; BI stack; vendor support | Licence cost (Enterprise is per core); Microsoft-centred ecosystem; lock-in |
| MySQL | Free, simple, fast for read-heavy web apps; hosted everywhere; huge community; proven sharding (Vitess) | Fewer advanced features; DDL isn't transactional; lenient settings to watch; Oracle ownership (MariaDB as an alternative) |
| PostgreSQL | Free with a permissive licence; strict integrity; advanced SQL; JSONB, PostGIS, pgvector; extensible; not tied to one cloud | VACUUM and bloat tuning; connection overhead (needs a pooler); scaling writes out needs Citus or sharding |
| NoSQL (MongoDB etc.) | Flexible schema; horizontal scale; high write throughput; the data model can match application objects | Weak or costly joins and multi-document transactions; duplicated data; must be designed around access patterns; ad hoc analytics is harder |

### Real-world examples

| Technology | Examples (from the companies' public engineering write-ups) |
|---|---|
| SQL Server | Stack Overflow runs on SQL Server with a .NET stack; widely used in banking, insurance and ERP systems (Microsoft Dynamics) |
| MySQL | Facebook, GitHub and Shopify run large MySQL fleets; YouTube built Vitess to shard MySQL; Wikipedia runs on MariaDB; most WordPress and Magento sites |
| PostgreSQL | Instagram's main data store was sharded PostgreSQL; Notion shards PostgreSQL; GitLab.com runs on PostgreSQL |
| NoSQL | Amazon built Dynamo (the ancestor of DynamoDB) to keep the shopping cart always writable; Netflix stores viewing history in Cassandra; Discord moved its messages from MongoDB to Cassandra and later to ScyllaDB as they grew to trillions |

---

## 3.3 Database selection

### How to decide

Ask these questions in order:

1. What shape is the data? Tables with relationships and rules, or documents of varying shape?
2. How costly is a wrong or stale value? For money, it is very costly.
3. What are the query patterns: ad hoc reporting, or fixed lookups by key?
4. What is the scale: reads and writes per second, data size, growth?
5. What does the team know, and what ecosystem is it in? For .NET on Azure, SQL Server is the natural default.
6. What are the constraints: cost and licensing, hosting, compliance (encryption, auditing, data residency)?

Most large systems end up **polyglot**: a relational system of record plus specialized stores around it.

### When and why to choose each

| Database | Choose it when | Avoid it when |
|---|---|---|
| SQL Server | You work in .NET or Azure, and want enterprise features (high availability, encryption, auditing, temporal history, columnstore) built in, with BI tools and vendor support | Licence cost is a problem, or you need an open-source stack that isn't tied to one cloud |
| MySQL | Read-heavy web applications with straightforward schemas; cost matters; you want the widest hosting choice and proven web-scale sharding | You need advanced SQL, rich data types or transactional schema changes |
| PostgreSQL | Integrity and complex queries matter; you want relational and JSON data in one database, geospatial queries (PostGIS) or vector search (pgvector); open source | You need write throughput beyond one primary and don't want to add Citus or sharding |
| MongoDB / NoSQL | The data shape varies or changes often; whole aggregates are read by key; massive write volume or global distribution | The data is highly relational, you need multi-entity transactions everywhere, or heavy ad hoc reporting |

### Banking applications

Requirements: money is never lost or duplicated, strong consistency, a complete audit trail, regulatory compliance,
high availability.

* **Choice:** SQL Server for a bank on the Microsoft stack, or PostgreSQL for an open-source, cloud-native fintech.
  Either holds the accounts and the ledger.
* **Why:**
  * A transfer changes two accounts and adds ledger entries, which needs multi-row ACID transactions, constraints
    such as `Balance >= 0`, and strict isolation.
  * SQL Server adds temporal tables (automatic row history for auditors), Always Encrypted and Always On
    availability groups.
  * PostgreSQL offers true serializable isolation and streaming replication.
  * MySQL with InnoDB is also ACID and would work, but has fewer of these features built in.
* **Around it:**
  * Redis for sessions, one-time passwords and rate limiting, never as the record of balances.
  * Kafka for transaction events going to fraud detection and notifications, published through an outbox.
  * Elasticsearch for searching statements.
* **Avoid:** an eventually consistent NoSQL store as the ledger. It can be done (Monzo built its bank on Cassandra),
  but then the bank has to engineer the consistency guarantees itself.

### E-commerce applications

Requirements: a catalog whose products have very different attributes, search, carts, orders and payments,
inventory that must not be oversold, traffic spikes during sales.

* **Choice:** MySQL or PostgreSQL (SQL Server in Microsoft shops) for orders, payments, customers and inventory.
* **Why:** an order is a transaction across several rows, and overselling is prevented with an atomic update:

  ```sql
  UPDATE Inventory SET Quantity = Quantity - @qty
  WHERE ProductId = @productId AND Quantity >= @qty;   -- 0 rows affected means out of stock
  ```

* **Around it:**
  * MongoDB, or PostgreSQL `JSONB`, for catalog attributes (shoes have sizes, TVs have resolutions).
  * Redis for carts, sessions and cached product pages.
  * Elasticsearch for product search with filters.
  * Kafka for `OrderPlaced` events to shipping, email and analytics.
* **In practice:** Shopify runs on MySQL, and Amazon designed Dynamo so the cart stays writable even during
  failures.

### Social media applications

Requirements: hundreds of millions of users and an enormous write volume (posts, likes, comments, messages). The
system also has to serve feeds, follower graphs and users worldwide. A like count may lag by a second, but a direct
message must never be lost.

* **Choice:** a different store for each kind of data:
  * **Users and settings:** PostgreSQL or MySQL, sharded at scale (Instagram used sharded PostgreSQL).
  * **Posts, comments and messages:** a wide-column store such as Cassandra or ScyllaDB. Discord stores messages
    partitioned by channel and time bucket.
  * **Relationships:** a graph store, or an adjacency model on top of MySQL, as in Facebook's TAO.
* **Around it:**
  * Redis for counters, feeds and trending lists.
  * Elasticsearch for searching people, posts and hashtags.
  * Object storage with a CDN for photos and videos; the database holds only metadata and URLs.
  * Kafka for activity events.
* **Why not one relational database:** a single primary can't absorb that write volume. Most reads are "the latest N
  items for this key", which a wide-column store answers from one partition.

### Email and SMS applications

Requirements:

* Accept send requests through an API, queue them, and send through providers with retries.
* Track each message's status (queued, sent, delivered, failed).
* Manage templates and opt-out lists (a legal requirement).
* Apply rate limits per recipient and per provider.
* Store a huge volume of status events, kept for a limited time.
* Answer support questions such as "did this user get the code?".

The choice:

* **Accounts and rules:** PostgreSQL or SQL Server for accounts, templates, campaigns, opt-out lists and billing.
  These need integrity, for example a unique constraint on tenant + recipient for opt-outs.
* **Delivery logs:** a NoSQL store with built-in expiry, because the logs are huge, append-only and deleted after
  30–90 days. Options include Cassandra's `USING TTL`, a MongoDB TTL index
  (`db.deliveryLogs.createIndex({ createdAt: 1 }, { expireAfterSeconds: 2592000 })`) or DynamoDB TTL.
* **Around it:**
  * Redis for one-time codes (TTL 5 minutes), rate limits and de-duplication keys.
  * Elasticsearch to search the logs by recipient or message ID.
  * RabbitMQ for send jobs (one-time codes take priority over marketing; delayed retries), or Kafka for the
    high-volume status events.
* **Link to this project:** the project is the intake half of such a system. The API validates and publishes, and the
  consumer stores each request exactly once. The `Idempotency-Key` header prevents the classic bug where a client
  retry sends the same SMS twice.

### Real-time analytics applications

Requirements: continuous ingestion (clicks, orders, sensor readings), dashboards that are fresh within seconds,
aggregations over time windows, huge append-only data.

* **Choice:** specialized stores fed by Kafka. These are column-oriented OLAP databases (ClickHouse, Apache Druid,
  Apache Pinot) or time-series databases. LinkedIn built Pinot for "Who viewed your profile", Netflix uses Druid, and
  Cloudflare runs its analytics on ClickHouse.
* **Among the databases in this section:**
  * **PostgreSQL** with the TimescaleDB extension (hypertables, continuous aggregates) works well at moderate scale.
  * **SQL Server** with columnstore indexes gives real-time operational analytics directly on transactional tables in
    Microsoft shops.
  * **Cassandra** handles raw time-series writes, with pre-computed rollups.
  * **MySQL** is the weakest fit: it is a row store not built for large scans.
* **Why:** analytics reads a few columns over many rows, which is exactly what columnar compression and vectorized
  execution speed up.

### Applications handling large volumes of structured and unstructured data

Example: a hospital, with structured patient records, free-text doctors' notes, scanned documents, X-ray images and
device readings. Or insurance claims, with forms, photos, PDFs and emails.

* **Choice: polyglot persistence**

  | Data | Store |
  |---|---|
  | Structured core (patients, claims, payments) | SQL Server or PostgreSQL |
  | Semi-structured (forms that vary by type, JSON from devices) | PostgreSQL `JSONB` with GIN indexes, SQL Server JSON functions, or MongoDB when the volume needs sharding |
  | Unstructured binaries (images, PDFs, video) | Object storage (Azure Blob Storage, S3), with the URL and metadata in the database; not large blobs in table rows |
  | Text inside notes and scanned documents (after OCR) | Elasticsearch for full-text search |
  | Long-term analytics | A data lake (Parquet or Delta files) queried with Spark, Synapse or Databricks |

  Kafka moves data between these stores.
* **Why:** no single database does all of this well. For a smaller system, PostgreSQL with `JSONB` plus blob storage
  is a good compromise.

### Summary

| Scenario | Primary database | Supporting stores | Main reason |
|---|---|---|---|
| Banking | SQL Server or PostgreSQL | Redis, Kafka, Elasticsearch | ACID, constraints, audit, high availability |
| E-commerce | MySQL or PostgreSQL | MongoDB or JSONB, Redis, Elasticsearch, Kafka | Transactional orders and inventory; flexible catalog |
| Social media | Sharded MySQL/PostgreSQL plus Cassandra/ScyllaDB | Redis, Elasticsearch, object storage, Kafka | Write volume and scale-out |
| Email and SMS | PostgreSQL or SQL Server, plus Cassandra or MongoDB for logs | Redis, Elasticsearch, RabbitMQ or Kafka | Integrity for accounts; expiring, high-volume logs |
| Real-time analytics | ClickHouse, Druid or Pinot; or PostgreSQL + TimescaleDB; or SQL Server columnstore | Kafka, stream processing | Columnar scans and aggregation |
| Structured + unstructured | SQL Server or PostgreSQL, plus MongoDB or JSONB | Object storage, Elasticsearch, a data lake | Each kind of data in the store built for it |

### Why SQL Server in this project

The assignment requires SQL Server, and it also fits the data:

* The data is structured, immutable records with a fixed schema.
* The design relies on a unique constraint for idempotency and on CHECK constraints for validation.
* Every insert is a single-row ACID transaction.
* EF Core's SQL Server provider and the free Developer edition in Docker suit a .NET project.

Switching databases would change little code:

| What changes | PostgreSQL | MySQL | MongoDB |
|---|---|---|---|
| EF Core provider | `Npgsql.EntityFrameworkCore.PostgreSQL` | `Pomelo.EntityFrameworkCore.MySql` | `MongoDB.EntityFrameworkCore`, or the MongoDB driver |
| Duplicate detection in the repository | SQLSTATE 23505, or `ON CONFLICT DO NOTHING` | Error 1062 | Duplicate-key error E11000 from a unique index on `messageId` |
| Schema script | `uuid`, identity column, `timestamptz` | `BINARY(16)`, `AUTO_INCREMENT`, `utf8mb4` | A unique index instead of a table; validation through a `$jsonSchema` validator |

---

## 3.4 Redis

### What is Redis?

Redis (short for "Remote Dictionary Server", created in 2009) is an **in-memory data store**. Every key and value
lives in RAM. Values aren't just strings but data structures: hashes, lists, sets, sorted sets, streams, bitmaps,
HyperLogLogs and geospatial indexes. Clients send short commands such as `GET`, `SET`, `INCR` or `ZADD` over TCP. It
is used as a cache, session store, rate limiter, leaderboard, lightweight message broker and lock service.

On licensing: Redis moved to source-available licences in 2024. The Linux Foundation fork, Valkey, keeps the
original BSD licence, and Redis 8 added AGPLv3 as an option. Managed services include Azure's Redis offerings, AWS
ElastiCache and Redis Cloud.

### Why do we need Redis?

* **Speed:** a database query typically takes milliseconds to tens of milliseconds (disk, query planning, network).
  A Redis lookup inside the same data centre takes well under a millisecond.
* **Offloading:** a product page read 1,000 times a second shouldn't cost 1,000 database queries a second.
* **Shared state between instances:** when an API runs 5 instances behind a load balancer, in-process memory isn't
  shared. Sessions, rate-limit counters, locks and idempotency keys must live somewhere every instance can see.
* **Ready-made structures:** a leaderboard or a "users online now" set is one command instead of a table and queries.

### What is caching?

Caching means keeping a copy of data in faster storage so that later reads don't go to the slower source. Caches
exist at every layer: the browser, a CDN, in-process memory (`IMemoryCache`), a distributed cache (Redis), and the
database's own buffer pool.

| Pattern | How it works | Example |
|---|---|---|
| Cache-aside (lazy loading) | The application reads the cache; on a miss it loads from the database and stores the result | Product pages; the most common pattern |
| Read-through | The cache library loads missing entries itself | `HybridCache.GetOrCreateAsync` |
| Write-through | Every write updates the database and the cache together | User profile updates |
| Write-behind | Writes go to the cache and are flushed to the database later; fast, but data is at risk if the cache fails | View counters saved to the database every minute |

Cache-aside with StackExchange.Redis (the .NET client written by Stack Overflow's team):

```csharp
public async Task<ProductDto?> GetProductAsync(int id)
{
    var key = $"product:{id}";
    var cached = await _redis.StringGetAsync(key);
    if (cached.HasValue)
        return JsonSerializer.Deserialize<ProductDto>(cached.ToString());          // cache hit

    var product = await _db.Products.AsNoTracking()                                 // cache miss: go to the database
        .Where(p => p.Id == id)
        .Select(p => new ProductDto(p.Id, p.Name, p.Price))
        .FirstOrDefaultAsync();

    if (product is not null)
        await _redis.StringSetAsync(key, JsonSerializer.Serialize(product), TimeSpan.FromMinutes(10));   // store with a TTL
    return product;
}
```

When the product changes, delete the key (`KeyDeleteAsync`) so that the next read reloads it.

Don't cache:

* data that must be exactly current, such as account balances or stock levels at the moment of checkout
* data that is rarely read twice

### How does Redis work?

* **Memory:** the whole dataset sits in RAM, in one large hash table from key to value.
* **One command at a time:** a single event loop executes commands one after another (network I/O can use extra
  threads since Redis 6). Every command is therefore atomic without locks: `INCR` from 100 clients at once never
  loses an update. The flip side is that one slow command, such as `KEYS *` on millions of keys, blocks everyone; use
  `SCAN` instead.
* **Persistence (optional):** RDB snapshots (a point-in-time dump every few minutes) and/or AOF (a log of every
  write, flushed to disk every second by default, so up to about a second of writes can be lost). A pure cache can
  run with neither.
* **Availability and scaling:**
  * Replicas copy the primary asynchronously.
  * Sentinel promotes a replica if the primary fails.
  * Redis Cluster splits the keyspace into 16,384 hash slots across several primaries, using
    `slot = CRC16(key) mod 16384`. A part of the key name in `{braces}` keeps related keys in the same slot.
* **Eviction:** when memory reaches `maxmemory`, a policy decides what happens:
  * `noeviction` (the default): writes fail.
  * Other policies, such as `allkeys-lru`, `allkeys-lfu` and `volatile-ttl`, remove keys instead.

  For a cache, `allkeys-lru` or `allkeys-lfu` is the usual choice.
* **Extras:**
  * `MULTI`/`EXEC` transactions: queued commands run together, but there is no rollback.
  * Lua scripts and functions for atomic multi-step logic.
  * Pub/sub messaging.
  * Streams: an append-only log with consumer groups, like a small in-memory Kafka.

### What is TTL (time to live)?

TTL is how long a key exists before Redis deletes it automatically.

```text
SET otp:user:42 "482913" EX 300     # the code disappears after 5 minutes
TTL otp:user:42                     # 297 seconds left (-1 = no TTL, -2 = the key doesn't exist)
EXPIRE session:abc123 1800          # set again on every request = a sliding 30-minute session
PERSIST session:abc123              # remove the TTL
```

Redis removes expired keys when they are accessed, and also with a background sweep that samples keys that have a
TTL.

Choosing a TTL is a trade-off: a longer TTL gives more hits but staler data.

| Data | Typical TTL | Reason |
|---|---|---|
| One-time code | 5 min | Security requirement |
| Login session | 30 min, sliding | Expires only when the user is idle |
| Product price | 1–5 min | Prices change, and stale prices annoy customers |
| Product description | 1 hour or more | Rarely changes; delete the key on update |
| Rate-limit window | 60 s | The length of the window itself |
| "Not found" result | 30 s | Negative caching protects the database from repeated misses |
| Idempotency key | 60 min | This project's `Idempotency:ExpirationMinutes` |

Add some random jitter, for example ±10%. Otherwise thousands of keys created together all expire in the same second
and send a burst of queries to the database.

### What is the difference between Redis and traditional databases?

| | Redis | Traditional database (SQL Server, PostgreSQL …) |
|---|---|---|
| Storage | RAM, optionally persisted | Disk, with a memory cache |
| Latency | Under a millisecond | Milliseconds and up |
| Data model | Keys with typed structures | Tables with a schema and constraints |
| Queries | By key, plus structure commands; no joins or ad hoc SQL | Any SQL query, joins, aggregation |
| Durability | Configurable: the last second may be lost, and asynchronous replication can lose acknowledged writes during a failover | Committed transactions are durable |
| Transactions | `MULTI`/`EXEC`, without rollback or isolation levels | Full ACID |
| Capacity and cost | Limited by RAM; expensive per GB | Terabytes on cheaper disk |
| Typical role | Cache, shared short-lived state | System of record |

Redis complements a database; it rarely replaces it.

### What are cache hits and cache misses?

* **Hit:** the data is found in the cache.
* **Miss:** the data isn't there, so the application goes to the source and usually fills the cache.
* **Hit ratio:** hits ÷ (hits + misses).

A worked example: 1,000 requests per second for product pages, where Redis answers in 0.5 ms and the database in
20 ms.

* **At a 95% hit ratio:** the average is about 0.95 × 0.5 ms + 0.05 × (0.5 + 20) ms ≈ 1.5 ms instead of 20 ms, and
  the database serves 50 queries per second instead of 1,000.
* **At a 60% hit ratio:** the database still gets 400 queries per second.

That is why the hit ratio is the number to watch. Redis reports it in `INFO stats` (`keyspace_hits`,
`keyspace_misses`).

**Common causes of misses:**

* a cold cache after a restart
* TTLs that are too short
* evictions because memory is full
* keys that include something that varies (a timestamp or user ID in the key for shared data)
* invalidation after updates

**Two related problems:**

* **Stampede:** a popular key expires and hundreds of requests hit the database at once. Fix it with request
  coalescing (which `HybridCache` does) or early refresh.
* **Penetration:** requests for IDs that don't exist always miss. Fix it with negative caching.

**In this project:** the idempotency store is a cache. The E2E run (PUB-24) and folder 4 of the
[Postman collection](../postman/KafkaMessaging.postman_collection.json) show every outcome:

| Request | Cache result | What happens |
|---|---|---|
| First request with an `Idempotency-Key` | Miss | The message is published and the result stored for 60 minutes |
| Same request again | Hit | Same `messageId`, `Idempotent-Replayed: true`, nothing published |
| Same key, different payload | Hit, but the stored request doesn't match | `422` |

### Advantages and limitations

| Advantages | Limitations |
|---|---|
| Sub-millisecond latency | RAM is expensive and limits the dataset size |
| Atomic operations on rich data structures | Durability trade-offs (see above) |
| Built-in TTL per key | No ad hoc queries or joins |
| Replication, failover and clustering | One slow command blocks the instance; very large or very hot keys hurt |
| Simple commands; clients for every language (in .NET, StackExchange.Redis, `IDistributedCache` and `HybridCache`) | Invalidation and staleness are the application's problem |
| | In a cluster, multi-key commands work only within one hash slot; licence changes to evaluate (Valkey is an alternative) |

### Real-world use cases and examples

| Use case | How | Example |
|---|---|---|
| Caching database results and pages | Cache-aside with a TTL | Stack Overflow caches heavily in Redis in front of SQL Server |
| Session store | ASP.NET Core `AddStackExchangeRedisCache` plus `AddSession` | A shop with 10 web servers keeps users signed in whichever server answers |
| Rate limiting | `INCR rate:{apiKey}:{minute}` plus `EXPIRE … 60`; reject above 100 | Public API limits; limits on code requests per user |
| Leaderboard | `ZADD leaderboard 1720 player:3`, `ZRANGE leaderboard 0 9 REV WITHSCORES`, `ZREVRANK leaderboard player:3` | A game's top 10 and "your rank" |
| Counters | `INCR views:video:123`, flushed to the database periodically | View and like counts |
| Nearby search | `GEOADD drivers 77.5946 12.9716 driver:12`, then `GEOSEARCH drivers FROMLONLAT 77.59 12.97 BYRADIUS 3 km ASC COUNT 5` | Ride-hailing and food delivery: the nearest drivers |
| Distributed lock | `SET lock:invoice:42 <token> NX PX 30000` | Only one instance generates a given invoice |
| De-duplication | `SET idem:{key} <result> NX EX 3600` | Exactly what this project's `Idempotency-Key` needs across instances |
| Timelines and feeds | Lists or sorted sets per user | Twitter built its timeline cache on Redis |

**In this project:**

* **Current setup:** `HybridCache` is registered without a distributed cache in
  [PublisherServiceCollectionExtensions.cs](../src/Messaging.Publisher.Api/Extensions/PublisherServiceCollectionExtensions.cs).
* **The limitation:** idempotency keys live in each publisher instance's memory and are lost on restart. Duplicate
  rows are still impossible, because the deterministic `messageId` lets the database reject them.
* **Sharing the keys:** this would take two lines plus the `Microsoft.Extensions.Caching.StackExchangeRedis` package:

  ```csharp
  services.AddStackExchangeRedisCache(options => options.Configuration = configuration.GetConnectionString("Redis"));
  services.AddHybridCache();   // automatically uses the registered Redis cache as its second level
  ```

* **Planned extension:** the design in section 8 of [Concepts.md](Concepts.md) also caches a
  `GET /api/messages/{messageId}` endpoint this way, for 5 minutes.

---

## 3.5 Elasticsearch

### What is Elasticsearch?

Elasticsearch is a **distributed search and analytics engine** built on the Apache Lucene library (first released in
2010).

* **How you use it:** you store JSON documents through a REST API, and it indexes every field, so you can search,
  filter and aggregate them in milliseconds across a cluster of servers.
* **Part of a stack:** it is the core of the Elastic Stack, with Kibana for dashboards and Logstash, Beats or Elastic
  Agent for ingestion.
* **Licensing:** the licence changed from Apache 2.0 in 2021, and AWS forked the project as OpenSearch. Since 2024,
  AGPLv3 is offered again as an option.

### Why do we need Elasticsearch?

A relational database answers "the row with ID 42" or "orders where Status = 'Paid'" perfectly, but it is poor at
"find what the user *meant*". Suppose a customer types **"runing shoes for men"**:

* **With SQL:** `WHERE Name LIKE '%runing%'` finds nothing because of the typo, and it can't rank results. The
  leading `%` also prevents index use, so it scans the whole table.
* **With Elasticsearch:** it matches "Men's Running Shoes" through fuzzy matching and stemming, and ranks the best
  matches first. In the same request, it also highlights the matched words and returns facet counts (brand, price
  range, size).

The same engine also searches billions of log lines, for example "all errors from the payment service with
correlation ID X in the last hour".

### How does Elasticsearch work?

1. **Indexing:** a new document is routed to a primary shard, using `shard = hash(_routing) % number_of_primary_shards`
   (the routing value defaults to the document's `_id`).
   * **Analysis:** text fields go through an **analyzer**: a tokenizer, plus filters such as lowercasing, stop-word
     removal, stemming and synonyms.
   * **Inverted index:** the resulting terms are added to an **inverted index**.
   * **Durability:** the document is also written to a translog and copied to the replica shards.
2. **Near-real-time:** every second by default (`refresh_interval`), new documents are written into a new Lucene
   segment and become searchable. Segments are merged in the background. Getting a document by its ID is immediate;
   a search sees it after the next refresh.
3. **Searching:** the node that receives a query sends it to one copy of every shard.
   1. **Query phase:** each shard returns its top hits with scores.
   2. **Merge:** the node combines the results.
   3. **Fetch phase:** it fetches the matching documents.

   Relevance is scored with **BM25**:
   * rare terms count more than common ones
   * more occurrences count more
   * matches in short fields count more

   Aggregations are computed per shard and merged the same way.
4. **Cluster:** nodes have roles. Master-eligible nodes manage the cluster state, data nodes store shards, and ingest
   nodes pre-process documents. Shards are rebalanced automatically when nodes join or leave.

An inverted index for three messages:

```text
Doc 1: "Order 1234 has been placed"
Doc 2: "Refund for order 1234 delayed"
Doc 3: "Payment delayed"

Term      Documents
order     1, 2
1234      1, 2
placed    1
refund    2
delayed   2, 3
payment   3
```

A search for "delayed order" looks up two short lists instead of scanning every row, and document 2 contains both
terms, so it ranks first. An English analyzer would also drop stop words such as "has" and "for", and reduce
"delays" and "delaying" to the same term as "delayed".

### What are indexes, documents, shards and replicas?

* **Document:** one JSON object with an `_id`, the unit you index and get back. It is like a row, but can contain
  nested objects and arrays.
* **Index:** a collection of documents with a **mapping** that defines the field types. It is like a table plus all
  of its indexes.
  * `text` fields are analyzed for full-text search.
  * `keyword` fields hold exact values for filters, sorting and aggregations.
  * Other types include `date`, numbers, `geo_point`, `nested` and `dense_vector`.

  Logs usually go into time-based indices (or data streams), so old data is dropped by deleting whole indices with
  index lifecycle management.
* **Shard:** an index is split into primary shards. Each shard is a self-contained Lucene index holding part of the
  documents, so an index can be larger than one server and searched in parallel.
  * **Fixed count:** the number of primary shards is fixed when the index is created, because the routing formula
    depends on it. Changing it means reindexing (or using the split and shrink APIs). It's the same reason adding
    partitions to a Kafka topic changes which partition a key goes to.
  * **Size:** a common guideline is shards of roughly 10–50 GB.
* **Replica:** a copy of a primary shard on a different node. Replicas provide failover (a replica is promoted if its
  primary's node dies) and extra read capacity (searches can use any copy). The replica count can be changed at any
  time.

**Example:** an index with 3 primaries and 1 replica on 3 nodes has 6 shard copies, 2 per node, and a primary and its
replica are never on the same node.

* If node 2 fails, the replicas of its primaries are promoted, and cluster health turns **yellow**: all data is
  available, but some replicas are missing.
* Health returns to **green** once new replicas are built on the other nodes.
* **Red** means some primary shard has no copy left.

A mapping for this project's messages:

```json
PUT /messages
{
  "settings": { "number_of_shards": 3, "number_of_replicas": 1 },
  "mappings": {
    "properties": {
      "messageId":     { "type": "keyword" },
      "content":       { "type": "text", "analyzer": "english" },
      "sender":        { "type": "keyword" },
      "correlationId": { "type": "keyword" },
      "createdAtUtc":  { "type": "date" }
    }
  }
}
```

A search for "refund delayed" from `order-service` in the last 7 days, with typo tolerance, highlighting and a count
per day:

```json
GET /messages/_search
{
  "query": {
    "bool": {
      "must":   [ { "match": { "content": { "query": "refund delayed", "fuzziness": "AUTO" } } } ],
      "filter": [
        { "term":  { "sender": "order-service" } },
        { "range": { "createdAtUtc": { "gte": "now-7d" } } }
      ]
    }
  },
  "highlight": { "fields": { "content": {} } },
  "aggs": { "per_day": { "date_histogram": { "field": "createdAtUtc", "calendar_interval": "day" } } }
}
```

* `must` clauses contribute to the relevance score.
* `filter` clauses are simple yes/no conditions, and Elasticsearch caches them.

### What is full-text search?

Full-text search finds the *words* in text the way a person means them, rather than matching exact strings. It
relies on several techniques:

* **Analysis:** "Refunds DELAYED for Orders!" is lowercased, punctuation and the stop word "for" are removed, and the
  words are reduced to their roots, leaving roughly `refund`, `delay` and `order`. The query goes through the same
  analyzer, so "order delays" matches.
* **Relevance ranking** with BM25.
* **Fuzzy matching:** "runing" finds "running".
* **Phrase and proximity search:** "order delayed" as a phrase.
* **Synonyms:** TV and television.
* **Autocomplete:** search-as-you-type.
* **Highlighting** of matched words.
* **Language analyzers:** there is one for Hindi, among many others.
* **Vector (semantic) search:** finds matches by meaning.

Databases can do some of this themselves:

* **SQL Server Full-Text Search:** `CONTAINS` and `FREETEXT`, ranked through `CONTAINSTABLE`.
* **PostgreSQL:** `tsvector` and `tsquery` with GIN indexes.

Both handle word search with stemming and basic ranking. For a modest need, such as searching this project's
`Content` column, that may be enough without an extra system. Choose Elasticsearch when you need typo tolerance,
tuned relevance, facets, autocomplete, very large data or log analytics.

### Difference between Elasticsearch and relational databases

| | Elasticsearch | Relational database |
|---|---|---|
| Built for | Search, relevance ranking and aggregations over large data | Transactions, integrity and exact queries |
| Data model | JSON documents, denormalized | Normalized tables |
| Schema | A mapping; changing a field's type requires reindexing | DDL migrations |
| Joins | Very limited (nested documents, parent/child); denormalize instead | Full joins |
| Transactions | Atomic per document, with optimistic concurrency; no multi-document transactions | Multi-statement ACID |
| Freshness | Near-real-time (about 1 s) for search | Immediately consistent |
| Query language | JSON Query DSL (an SQL interface also exists) | SQL |
| Scaling | Shards and replicas across nodes | Vertical, replicas; sharding takes extra work |
| Role | A derived index that can be rebuilt | The source of truth |

### Advantages and limitations

| Advantages | Limitations |
|---|---|
| Fast full-text search with relevance ranking | Not designed to be the system of record: no multi-document transactions, search is near-real-time |
| Rich queries and aggregations | Needs plenty of memory and disk (JVM heap, file cache) |
| Scales horizontally; replicas for high availability | Operational work: shard sizing, mapping explosions from dynamic mapping, cluster upgrades |
| Flexible JSON documents | Changing a mapping means reindexing |
| Kibana for visualization | Deep pagination is expensive: `from` + `size` is capped at 10,000 results by default (use `search_after`) |
| Mature ecosystem for logs, metrics and security | The index must be kept in sync with the source; licence to evaluate (OpenSearch is an alternative) |

### Real-world use cases and examples

| Use case | Example |
|---|---|
| Product search with facets and autocomplete | Online shops: "red running shoes under ₹3,000, size 9", with brand and price filters |
| Site and Q&A search | Stack Overflow's search runs on Elasticsearch; Wikipedia's on-site search (CirrusSearch) was built on it |
| Code search | GitHub used Elasticsearch for code search for years before building its own engine |
| Log analytics and observability (the ELK stack) | Every service ships its logs; Kibana answers "errors from payment-service in the last 15 minutes" |
| Security analytics | Login events and firewall logs searched for suspicious patterns |
| Geo search | "Restaurants within 2 km that are open now", using `geo_distance` queries |

**In this project (designed, not implemented):**

* **Search indexer:** section 8 of [Concepts.md](Concepts.md) adds a second consumer group, `messages-search-indexer`.
  It reads the same `messages` topic and indexes each message with `_id = messageId`, so indexing the same message
  twice simply overwrites it.
* **Search endpoint:** a `GET /api/messages/search?q=…` endpoint would query the index.
* **Rebuildable:** because the index is derived from Kafka, it can be rebuilt by resetting that group's offsets.
* **Logs too:** the apps' Serilog logs already carry `CorrelationId`, `MessageId`, topic, partition and offset as
  structured properties. Shipping them to Elasticsearch with an Elastic Serilog sink would let Kibana show one
  message's whole journey with a single filter.

---

## 3.6 Redis vs Elasticsearch

### Key differences

| | Redis | Elasticsearch |
|---|---|---|
| Category | In-memory key-value and data-structure store | Distributed search and analytics engine (Lucene) |
| Main job | Extremely fast reads and writes by known key; shared short-lived state | Find, rank and aggregate documents by their content |
| How you query | By key (`GET product:42`) or with structure commands (`ZADD`, `INCR`) | Full-text, filters, ranges, geo and aggregations |
| Storage | RAM, with optional persistence | Disk segments, plus memory for caches |
| Latency | Under a millisecond | Milliseconds to tens of milliseconds, depending on the query |
| Freshness | Immediate | About 1 s for search (near-real-time) |
| Data volume | Limited by RAM | Terabytes to petabytes across a cluster |
| Data model | Strings, hashes, lists, sets, sorted sets, streams | JSON documents with mappings |
| Expiry | TTL per key, built in | No per-document TTL; time-based indices with lifecycle policies |
| Scaling | Replicas, and Redis Cluster hash slots | Shards and replicas |
| Typical result | One value, or a small set | A ranked list with facets |
| Source of truth? | Rarely | Rarely; it's a derived index |

### Purpose of each technology

* **Redis is for speed and shared state.** You already know the key ("product 42", "session abc", "rate counter for
  this API key this minute") and need the value in under a millisecond, or need an atomic counter, lock or ranking.
* **Elasticsearch is for finding things when you don't know the key.** The user has words, filters or a time range,
  and needs the most relevant matches, plus counts and charts.

### When to use Redis and when to use Elasticsearch

| Question | Use |
|---|---|
| Do I know the exact key, and need it fast? | Redis |
| Do I need a counter, rate limit, lock, leaderboard, session or short-lived token? | Redis |
| Do I need to find documents by words, rank them, tolerate typos or show facets? | Elasticsearch |
| Do I need to search and chart large volumes of logs or events? | Elasticsearch |
| Do I need transactions and the authoritative data? | Neither; use the database |

Misuses to avoid:

* **Searching with Redis by scanning keys:** that is O(n) and blocks the instance. The Redis Query Engine module can
  index data for simple searches, but it is limited by RAM.
* **Elasticsearch as a cache:** it is slower, heavier and refresh-delayed.
* **Elasticsearch as the primary database:** it has no transactions, and mapping changes need reindexing.

### Can Redis and Elasticsearch be used together?

Yes, and they often are, because they solve different parts of the same request. A real example: Stack Overflow's
published architecture uses SQL Server as the source of truth, Redis for caching and Elasticsearch for search.

**Example: product search in an online shop**

```text
Search:  user types "red running shoes"
         API --> Redis  GET search:v7:red running shoes:size=9:page=1
                  ├─ hit  --> return the cached result (under 1 ms)
                  └─ miss --> Elasticsearch query (fuzzy match, ranking, brand/price facets, about 20-50 ms)
                              --> SET the result in Redis with EX 60 --> return
Details: user opens product 42
         API --> Redis GET product:42 --> on a miss, read SQL Server and cache for 10 minutes (cache-aside)
Updates: price changes in SQL Server (the source of truth)
         --> outbox --> Kafka "product-changed" --> indexer consumer
             ├─ updates the Elasticsearch document for product 42
             ├─ deletes Redis key product:42
             └─ bumps the search cache version (v7 -> v8), so old cached results are no longer used
```

**Why this split works:**

* **Elasticsearch does what only it can do:** find and rank products from free text.
* **Redis absorbs repetition:** the same popular searches and product pages are requested thousands of times a
  minute.
* **SQL Server stays the truth:** it holds prices and stock, and checkout always reads it.
* **Kafka keeps the derived stores in sync:** if the search index is lost, it can be rebuilt by replaying the topic.

**The same split applies to this project's planned extension:**

* `GET /api/messages/{messageId}` is an exact-key lookup, so it would use Redis.
* `GET /api/messages/search?q=refund` is a text search, so it would use Elasticsearch, fed by its own consumer group.

---

## Technical decisions in this project

A summary for the demonstration: each decision, the alternatives, and why.

| Decision | Alternatives | Reasoning |
|---|---|---|
| Kafka as the broker | RabbitMQ, Azure Service Bus | Replay (offset reset), ordering per key, independent consumer groups for future consumers, days of retention. RabbitMQ would win for per-message priorities and delays, which this flow doesn't need |
| Key = `sender` | `messageId`, no key | Keeps each sender's messages in order. Keying by `messageId` spreads load more evenly but loses ordering; no key gives no ordering at all |
| 3 partitions | 1, or many | Up to 3 consumer instances can share the work, and partitioning is visible in the demo. Partitions can be added later, never removed |
| `acks=all` with the idempotent producer | `acks=1`, `acks=0` | No acknowledged message can be lost or duplicated by producer retries; the cost is a little latency |
| 202 only after Kafka's acknowledgement, with a 10 s timeout | Fire and forget | The client knows the message is safe, and gets a fast 503 instead of waiting 5 minutes (librdkafka's default) |
| Manual commit after the database work | Auto-commit, Kafka transactions | Auto-commit can lose messages after a crash; Kafka transactions can't include SQL Server. Commit-after-processing gives at-least-once |
| Unique `MessageId` constraint | An application-level "exists?" check | Turns redeliveries into no-ops even for two consumers at the same moment: effectively-once processing |
| `Seek` back on transient failures | Skip, or retry inside the handler without polling | A failed message can never be skipped, and the consumer keeps polling, so it stays in the group during long outages |
| Dead-letter topic for poison messages | Retry forever, or drop | One bad message can't block its partition, and nothing is silently lost; dead-lettered messages can be replayed after a fix |
| SQL Server with a clustered `BIGINT` key | PostgreSQL, MongoDB; a GUID as the clustered key | Required by the assignment and a good fit (constraints, ACID). Clustering on a GUID would fragment the table |
| In-memory `HybridCache` for `Idempotency-Key` | Redis now | Enough for one publisher instance. Redis as a second level is a two-line change, and the deterministic `messageId` already prevents duplicate rows |
| No Elasticsearch yet | Index in the consumer | Designed as a separate consumer group, so search can be added without touching the publisher or the existing consumer |

## Sources

Product facts come from each product's official documentation (Apache Kafka, RabbitMQ, Microsoft SQL Server, MySQL,
PostgreSQL, MongoDB, Redis, Elasticsearch). The real-world examples come from the companies' public papers and
engineering blogs, for example:

* *Kafka: a Distributed Messaging System for Log Processing* (LinkedIn, 2011)
* *Dynamo: Amazon's Highly Available Key-value Store* (2007)
* *TAO: Facebook's Distributed Data Store for the Social Graph* (2013)
* *How Discord Stores Trillions of Messages* (Discord, 2023)
* *Herding elephants: Lessons learned from sharding Postgres at Notion* (Notion, 2021)
* *Stack Overflow: The Architecture – 2016 Edition* (Nick Craver)
* *The technology behind GitHub's new code search* (GitHub, 2023)
