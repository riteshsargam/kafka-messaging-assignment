# Concepts: Kafka, message brokers, databases, caching and search engines

This document covers the theory behind the assignment (Task 4) and links each concept to where it is used in
this solution. The detailed research document for sections 3.1–3.6 (Kafka vs RabbitMQ, database fundamentals and
selection, Redis, Elasticsearch, Redis vs Elasticsearch) is [TechnicalResearch.md](TechnicalResearch.md).

---

## 1. Event-driven architecture

In an event-driven system, services communicate by publishing **events** (facts that happened, such as "message
submitted") instead of calling each other directly. The producer does not know who consumes the event.

| | Synchronous call (HTTP/RPC) | Event-driven (broker) |
|---|---|---|
| Coupling | Caller must know and reach the callee | Producer and consumers only share the topic and contract |
| Availability | Callee down = request fails | Broker stores events; consumers catch up later |
| Load | Spikes hit the callee directly | The broker buffers; consumers process at their own pace |
| Fan-out | One call per receiver | Any number of consumer groups read the same events |
| Consistency | Immediate | Eventual (the row appears shortly after the 202) |

In this solution the API returns **202 Accepted** after Kafka has stored the message; SQL Server is updated
asynchronously by the consumer. When the consumer or the database is down, the API keeps working (demonstrated by
INT-03 and INT-04).

---

## 2. Apache Kafka

### 2.1 Building blocks

| Concept | Meaning | In this solution |
|---|---|---|
| **Broker / cluster** | A Kafka server; several brokers form a cluster | One broker (`apache/kafka`) in Docker |
| **KRaft** | Kafka's built-in Raft-based metadata quorum, which replaced ZooKeeper (ZooKeeper was removed in Kafka 4.0) | `KAFKA_PROCESS_ROLES=broker,controller` |
| **Topic** | A named, append-only log of records | `messages`, `messages.dlt` |
| **Partition** | A topic is split into ordered logs; the unit of parallelism and ordering | `messages` has 3 partitions |
| **Offset** | Position of a record within a partition (0, 1, 2, ...) | Stored in `dbo.Messages.KafkaOffset` |
| **Record** | Key, value, headers, timestamp | Key = sender, value = JSON, headers = `correlation-id`, ... |
| **Replication** | Each partition has a leader and followers on other brokers | Replication factor 1 (single broker) |
| **ISR** (in-sync replicas) | Followers that are caught up with the leader | `acks=all` waits for all ISR |
| **Retention** | Records are deleted after a time or size limit, whether consumed or not | 7 days (`retention.ms=604800000`) |
| **Log compaction** | Alternative clean-up policy: keep only the latest record per key | Not used (every message matters) |

### 2.2 Producers

* **Partitioning:** records with the same key always go to the same partition (hash of the key); records without
  a key are spread across partitions. This solution keys by `sender`, so each sender's messages stay in order.
  Note: the .NET client (librdkafka) uses a CRC32-based partitioner by default and the Java client uses murmur2,
  so a mixed-language system should configure the same partitioner on all producers.
* **Acknowledgements:** `acks=0` (fire and forget), `acks=1` (leader only), `acks=all` (all in-sync replicas;
  the safest option, used here). With `min.insync.replicas=2` on a 3-broker cluster, `acks=all` survives the loss
  of one broker without losing acknowledged messages.
* **Idempotent producer:** the broker deduplicates the producer's own retries using a producer ID and sequence
  numbers, so a network retry cannot write a message twice or reorder it. Enabled here (`EnableIdempotence=true`).
* **Delivery timeout:** `message.timeout.ms` bounds how long a message may wait for an acknowledgement. The
  librdkafka default is 5 minutes; here it is 10 seconds, so an HTTP request fails fast with 503.
* **Batching:** `linger.ms` (5 ms here) lets the producer group records into batches for throughput.

### 2.3 Consumers and consumer groups

* A **consumer group** is a set of instances sharing a `group.id`. Each partition is assigned to exactly one
  member, so every record is processed once per group. Different groups read the same topic independently
  (fan-out). Tested by CON-19 (two instances, one group) and CON-20 (another group).
* **Partitions limit parallelism:** with 3 partitions, at most 3 instances of a group do work; extra instances stay
  idle as hot standbys.
* **Rebalancing:** when members join, leave or crash, the group coordinator reassigns partitions. Members are
  considered dead after `session.timeout.ms` without heartbeats (45 s by default), or when they do not poll within
  `max.poll.interval.ms` (5 min by default). The consumer here keeps polling while it retries, so a long database
  outage does not trigger a rebalance (CON-23). The *eager* protocol (default here) revokes all partitions during a
  rebalance; the *cooperative-sticky* protocol moves only the partitions that change owner.
* **Committed offsets** are stored in the internal `__consumer_offsets` topic. The committed value is the *next*
  offset to read. On restart (or after a rebalance) a consumer continues from the committed offset.
* **`auto.offset.reset`** applies only when a group has no committed offset: `earliest` (start from the oldest
  retained record, used here) or `latest` (only new records; the librdkafka default).
* **Lag** = log-end offset − committed offset. It shows how far behind a group is (`kafka-consumer-groups --describe`;
  the worker also logs it in its heartbeat).
* **Offline longer than retention:** if a group's committed offset points to deleted records, the consumer falls
  back to `auto.offset.reset`, and the records deleted in between are lost to that group. Retention must therefore
  exceed the longest expected consumer outage.

### 2.4 Commit strategies and delivery semantics

| Semantics | How | Risk |
|---|---|---|
| At-most-once | Commit before processing | A crash after the commit loses the message |
| At-least-once | Commit after processing (**used here**) | A crash before the commit redelivers the message (duplicate) |
| Exactly-once (Kafka) | Transactions + `read_committed` | Only for Kafka-to-Kafka pipelines; cannot include an external database |
| Effectively-once (**used here**) | At-least-once + idempotent consumer | Requires a unique key (here `MessageId`) |

Commit options: synchronous per message (used here: simplest, smallest reprocessing window, a broker round trip
per message), asynchronous or batched commits (higher throughput, larger window), or `enable.auto.offset.store=false`
with auto-commit (the application stores offsets after processing; the client commits them periodically).

### 2.5 Serialization and schema evolution

Records are bytes; producer and consumer must agree on the format. This solution uses JSON with a
`schemaVersion` field: the consumer rejects (dead-letters) versions it does not understand and ignores unknown
fields, so new optional fields can be added without breaking it. Larger systems often use Avro or Protobuf with
a **schema registry**, which stores schemas centrally and enforces compatibility rules (backward/forward) when a
schema changes.

### 2.6 Dead-letter and retry topics

A **poison message** can never be processed (malformed or invalid). If the consumer retried it forever, its
partition would be blocked. A **dead-letter topic (DLT)** takes such messages, with the failure reason and the
original position, so processing continues and the messages can be inspected and replayed later. Transient
failures are different: they must be retried, never dead-lettered. Some systems add **retry topics** with delays
(for example `messages.retry.1m`) to retry without blocking the partition; that trades ordering for throughput.

---

## 3. Message brokers compared

| | Apache Kafka | RabbitMQ | Azure Service Bus |
|---|---|---|---|
| Model | Distributed, partitioned **log** | **Queue** broker (AMQP), exchanges route to queues | Managed queues and topics/subscriptions |
| Consumption | Pull; consumers track offsets | Push to consumers; messages are removed when acknowledged | Pull (receive/complete); peek-lock |
| Retention and replay | Retains records for days or forever; any group can re-read (replay) | Deleted after acknowledgement (streams add replay) | Deleted after completion |
| Ordering | Per partition | Per queue (single consumer) | Per session |
| Throughput | Very high (millions of records/s per cluster) | High | Moderate (managed, quotas) |
| Routing | Topic and key only | Rich routing (direct, topic, fanout, headers) | Topic filters, sessions |
| Built-in features | Compaction, Kafka Streams, Connect | Priorities, TTL, dead-letter exchanges | Dead-lettering, scheduling, duplicate detection |
| Typical use | Event streaming, logs, analytics, event sourcing, change data capture | Task queues, request/reply, complex routing | Enterprise integration in Azure |

**Point-to-point vs publish/subscribe:** in a queue, each message goes to one consumer (competing consumers).
In pub/sub, each subscriber gets every message. Kafka offers both: consumers in the *same* group compete for
partitions (point-to-point); *different* groups each receive every record (pub/sub).

---

## 4. Databases

* **ACID:** *Atomicity* (all or nothing; DB-11), *Consistency* (constraints always hold; DB-04), *Isolation*
  (concurrent transactions do not see each other's partial work), *Durability* (committed data survives a crash).
* **Isolation levels** (SQL Server): `READ UNCOMMITTED` (dirty reads possible), `READ COMMITTED` (default),
  `REPEATABLE READ`, `SERIALIZABLE` (strictest), and the row-versioning `SNAPSHOT` / `READ_COMMITTED_SNAPSHOT`
  (readers do not block writers). Higher isolation means fewer anomalies but more blocking.
* **Constraints** move rules into the database so that no code path can bypass them: `PRIMARY KEY`, `UNIQUE`
  (the idempotency safeguard here), `CHECK` (non-blank text, non-negative offsets), `NOT NULL`, `DEFAULT`,
  `FOREIGN KEY`.
* **Indexes:** a *clustered* index defines the physical row order (here the identity `Id`, so inserts append at
  the end); *non-clustered* indexes are separate structures for lookups (here `MessageId` (unique),
  `CreatedAtUtc` and the Kafka position). Indexes speed up reads but cost space and write time. A random GUID as
  the clustered key would fragment the table, which is why `Id` is clustered and `MessageId` is not.
* **Normalization** removes redundancy (each fact stored once). This solution stores one table on purpose: the
  message is an immutable event record.
* **The dual-write problem:** writing to a database *and* a broker cannot be atomic without coordination. If an
  application inserts a row and then publishes an event, a crash between the two loses the event (or publishes an
  event for a rolled-back row). Common solutions:
  * **Transactional outbox:** write the event to an `Outbox` table in the same database transaction; a relay (or
    change data capture, such as Debezium) publishes it to Kafka afterwards.
  * **Inbox / processed-messages table:** the consumer records processed message IDs in the same transaction as
    its changes, which makes processing idempotent. This solution's `UQ_Messages_MessageId` is an inbox merged
    into the business table, because the business row *is* the processed message.
  * **Offsets in the database:** store the Kafka offset in the same transaction as the data and seek to it on
    start. That gives exactly-once processing into one database without relying on duplicate detection.

---

## 5. Caching

Caching keeps copies of frequently read data in fast storage to reduce latency and load.

| Kind | Examples | Pros | Cons |
|---|---|---|---|
| In-memory (in-process) | `IMemoryCache` | Fastest (no network), simple | Per instance, lost on restart, uses app memory |
| Distributed | Redis, `IDistributedCache` | Shared by all instances, survives app restarts | Network hop, serialization, another system to run |
| Hybrid (two levels) | `HybridCache` (.NET 9+): L1 in memory + optional L2 distributed | Fast hits, shared state, **stampede protection**, tags | Still eventually consistent between levels |

**Patterns**

* **Cache-aside (lazy loading):** read the cache; on a miss, load from the database and populate the cache. The
  most common pattern; the application controls everything.
* **Read-through:** the cache library loads missing entries itself (`HybridCache.GetOrCreateAsync` works like this).
* **Write-through:** writes go to the cache and the database together; reads are always fresh but writes are slower.
* **Write-behind (write-back):** writes go to the cache and are flushed to the database later; fast, but data can
  be lost if the cache fails.

**Expiration, eviction and invalidation:** *absolute* expiration (TTL) bounds staleness; *sliding* expiration keeps
hot items. When memory is full, entries are evicted (LRU = least recently used, LFU = least frequently used).
Invalidation (removing or updating entries when data changes) is the hard part. Typical options are short TTLs,
explicit removal after writes, tag-based invalidation, or events that tell caches to drop entries.

**Cache stampede:** when a popular entry expires, many requests miss at once and all hit the database. Remedies are
request coalescing (one loader, the others wait; built into `HybridCache`), early refresh and TTL jitter.

**Consistency:** a cache is a copy, so readers may see stale data within the TTL. Do not cache data that must be
strictly current (such as balances), or invalidate it reliably.

**In this solution:** the publisher uses `HybridCache` to remember `Idempotency-Key` results for 60 minutes.
Stampede protection guarantees that parallel retries with the same key publish only once (unit-tested with 20
concurrent requests). The cache is in-memory, so keys are per instance and lost on restart. Adding Redis as L2
(`AddStackExchangeRedisCache`) would share them across instances. Even without the cache, the deterministic
UUIDv5 `MessageId` keeps retries idempotent end to end, because the database deduplicates them.

---

## 6. Search engines

Search engines such as **Elasticsearch**, **OpenSearch** and **Azure AI Search** are built for full-text search
and analytics over large volumes of documents.

* **Inverted index:** maps each term to the documents (and positions) that contain it, like the index at the back
  of a book. Looking up a word is fast regardless of document size.
* **Analyzers:** at index and query time, text is *tokenized* (split into words), normalized (lower-cased,
  accents folded), stop words may be removed, and words are *stemmed* ("placed" matches "place"). Language-specific
  analyzers exist (for example Hindi or CJK).
* **Relevance scoring:** results are ranked, typically with **BM25** (term frequency, inverse document frequency
  and field length). Boosting, fuzzy matching (typos), synonyms and highlighting come built in.
* **Near-real-time:** new documents become searchable after a *refresh* (about 1 second by default), not
  immediately. The search index is a derived, eventually consistent copy, never the source of truth.
* **Scaling:** an index is split into shards with replicas and distributed over the nodes of a cluster.

| Need | SQL `LIKE '%term%'` | SQL Server full-text search | Search engine |
|---|---|---|---|
| Exact or prefix match on small data | Fine | Fine | Overkill |
| Word search, stemming, ranking | No (and `%term%` cannot use an index) | Yes (CONTAINS/FREETEXT) | Yes, richer |
| Typo tolerance, synonyms, facets, autocomplete | No | Limited | Yes |
| Logs and analytics at large scale | No | No | Yes |
| Transactions, constraints, source of truth | Yes | Yes | No |

---

## 7. Real-world use cases

| Technology | Use cases |
|---|---|
| Kafka | Order and payment events between microservices; notifications; website activity tracking; log and metrics aggregation; change data capture from databases (Debezium); event sourcing; IoT telemetry; stream processing (fraud detection, real-time dashboards) |
| Queue brokers | Background jobs (emails, image processing), request/reply, work distribution with priorities |
| Relational database | Orders, payments, users: data that needs transactions, constraints and joins |
| Cache | Sessions, product catalogs, configuration, computed results, rate-limit counters, idempotency keys |
| Search engine | Product and site search with autocomplete, log analytics (ELK/OpenSearch stack), document search, geo search |

A typical e-commerce flow combines them: the order service writes to SQL Server and publishes `OrderPlaced`
(through an outbox) to Kafka. The payment, shipping and email services consume it in their own consumer groups. A
search-indexing consumer keeps Elasticsearch up to date for product search, and Redis caches the catalog pages.

---

## 8. Optional extension (designed, not implemented)

The assignment lists caching and search as an optional practical bonus. The current solution already uses
`HybridCache` for idempotency. The extension would add:

1. **Query API with Redis cache-aside:** `GET /api/messages/{messageId}` reads `dbo.Messages` through
   `HybridCache` with Redis as L2 (TTL 5 minutes, logging cache hits and misses). Messages are immutable, so
   invalidation is not needed; a missing ID is cached briefly (negative caching) to protect the database.
2. **Search indexing consumer group:** a second worker with `GroupId = messages-search-indexer` reads the same
   `messages` topic and indexes documents into OpenSearch (document ID = `messageId`, so re-indexing is
   idempotent). A `GET /api/messages/search?q=...` endpoint queries the index. This shows that each consumer group
   receives every message independently, and that the index is a derived view that can be rebuilt by resetting
   the group's offsets.
