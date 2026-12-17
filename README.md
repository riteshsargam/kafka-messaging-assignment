# Kafka Messaging: Publisher API → Kafka → Consumer Worker → SQL Server

Two independent .NET 10 applications that demonstrate event-driven messaging with Apache Kafka:

* **Messaging.Publisher.Api** (ASP.NET Core Web API) validates messages received over HTTP and publishes them to
  a Kafka topic, waiting for the broker's acknowledgement.
* **Messaging.Consumer.Worker** (.NET Worker Service) consumes the topic and stores every message exactly once
  in SQL Server. It commits offsets only after the database work succeeded, dead-letters poison messages and
  survives Kafka and database outages without losing or duplicating data.

```mermaid
flowchart LR
    C([Client]) -->|"POST /api/messages"| P[Publisher API]
    P -->|"key = sender, acks = all"| T[("Kafka topic messages<br/>3 partitions")]
    T --> W[Consumer Worker<br/>group messages-consumer]
    W -->|"INSERT (unique MessageId)"| D[("SQL Server<br/>dbo.Messages")]
    W -->|poison messages| DLT[("messages.dlt")]
```

More detail: [docs/Architecture.md](docs/Architecture.md) (design and diagrams) ·
[docs/TestCases.md](docs/TestCases.md) (test cases with results) ·
[docs/evidence/E2E-Scenarios.md](docs/evidence/E2E-Scenarios.md) (end-to-end evidence and logs) ·
[docs/Concepts.md](docs/Concepts.md) (Kafka, brokers, databases, caching, search engines) ·
[docs/TechnicalResearch.md](docs/TechnicalResearch.md) (research document: Kafka vs RabbitMQ, databases, Redis, Elasticsearch).

---

## Contents

1. [Repository structure](#1-repository-structure)
2. [Prerequisites](#2-prerequisites)
3. [Quick start](#3-quick-start)
4. [Kafka setup and configuration](#4-kafka-setup-and-configuration)
5. [SQL Server setup](#5-sql-server-setup)
6. [Running the applications](#6-running-the-applications)
7. [API reference and sample requests](#7-api-reference-and-sample-requests)
8. [Configuration reference](#8-configuration-reference)
9. [Design decisions](#9-design-decisions)
10. [Verifying the flow](#10-verifying-the-flow)
11. [Running the tests](#11-running-the-tests)
12. [Deliverables](#12-deliverables)
13. [Troubleshooting](#13-troubleshooting)
14. [Known limitations and assumptions](#14-known-limitations-and-assumptions)

---

## 1. Repository structure

```text
├── src/
│   ├── Messaging.Contracts/          # Shared wire contract only: MessagePublishedEvent, JSON options, header names, limits
│   ├── Messaging.Publisher.Api/      # ASP.NET Core Web API (+ Messaging.Publisher.Api.http sample requests)
│   └── Messaging.Consumer.Worker/    # .NET Worker Service (BackgroundService)
├── tests/
│   ├── Messaging.Publisher.UnitTests/   # Unit tests + in-memory API tests (WebApplicationFactory, Kafka mocked)
│   ├── Messaging.Consumer.UnitTests/    # Unit tests of processing, offset rules, retries, worker loop, options
│   └── Messaging.IntegrationTests/      # Real Kafka + SQL Server via Testcontainers; end-to-end; secret scanning
├── database/
│   ├── CreateDatabases.sql           # MessagesDb + MessagesDb_Test (re-runnable)
│   ├── CreateMessagesTable.sql       # dbo.Messages, constraints, indexes (re-runnable)
│   └── CreateAppLogin.sql            # Least-privilege login messaging_app (SQLCMD mode)
├── scripts/
│   ├── Initialize-LocalEnvironment.ps1  # Creates .env with random passwords + the consumer's user secret
│   ├── Invoke-E2EScenarios.ps1          # End-to-end and failure scenarios against the real apps; writes evidence
│   ├── Invoke-SoakTest.ps1              # Continuous traffic for a fixed time (NFT-04); writes evidence
│   ├── Export-TestResults.ps1           # Converts the TRX files of a test run into docs/evidence/Test-Results.md
│   └── Demo-Helpers.ps1                 # Short commands for a live demo (Send-Message, Show-Rows, Show-Lag, Reset-Demo, ...)
├── docs/                             # Architecture, concepts, research document, test cases, coverage, evidence
├── postman/                          # Postman collection: requests plus automated tests for the API (Newman)
├── docker-compose.yml                # Kafka (KRaft), SQL Server, database initialization, optional Kafka UI
├── .env.example                      # Template for the git-ignored .env (passwords, ports)
├── Directory.Build.props / Directory.Packages.props   # Shared build settings, central package versions
└── KafkaMessaging.slnx
```

## 2. Prerequisites

| Tool | Version | Notes |
|---|---|---|
| .NET SDK | 10.0.100 or later | `dotnet --list-sdks`; `global.json` allows any 10.0 feature band |
| Docker Desktop / Docker Engine | 24+ with Linux containers | ~5 GB free memory (SQL Server needs 2 GB); Compose v2 (`docker compose`) |
| PowerShell | Windows PowerShell 5.1 or PowerShell 7 | For the helper scripts (on Linux/macOS use `pwsh`) |
| Optional | VS Code REST Client / Visual Studio, Postman or Node.js (for Newman), Kafka UI, SSMS or the VS Code MSSQL extension | |

NuGet packages (versions in [Directory.Packages.props](Directory.Packages.props)): Confluent.Kafka 2.16,
Microsoft.EntityFrameworkCore.SqlServer 10.0, Serilog.AspNetCore 10, Microsoft.Extensions.Caching.Hybrid,
Swashbuckle.AspNetCore.SwaggerUI; for tests xUnit 2.9, Moq 4.20, Microsoft.AspNetCore.Mvc.Testing,
Testcontainers.Kafka / Testcontainers.MsSql 4.17, coverlet. Docker images: `apache/kafka:3.9.0`,
`mcr.microsoft.com/mssql/server:2022-latest`, optional `ghcr.io/kafbat/kafka-ui`.

## 3. Quick start

```powershell
# 1. Secrets: creates .env (random passwords, git-ignored) and stores the consumer's connection string in user secrets
powershell -ExecutionPolicy Bypass -File scripts/Initialize-LocalEnvironment.ps1     # Linux/macOS: pwsh scripts/Initialize-LocalEnvironment.ps1

# 2. Infrastructure: Kafka (KRaft) on localhost:29092, SQL Server on localhost,14333, then the one-off db-init job
docker compose up -d
docker compose logs db-init          # ends with "Database initialization complete."

# 3. Build once, then run the two applications (two terminals; see section 6 for why --no-build)
dotnet build
dotnet run --no-build --project src/Messaging.Consumer.Worker
dotnet run --no-build --project src/Messaging.Publisher.Api --launch-profile http

# 4. Publish a message (PowerShell)
Invoke-RestMethod -Method Post -Uri http://localhost:5100/api/messages -ContentType 'application/json' `
  -Headers @{ 'X-Correlation-ID' = 'demo-001' } -Body '{"content":"Order 1234 has been placed","sender":"order-service"}'
```

Swagger UI: <http://localhost:5100/swagger> · Health: <http://localhost:5100/health> ·
Kafka UI (optional): `docker compose --profile ui up -d`, then <http://localhost:8088>.

## 4. Kafka setup and configuration

[docker-compose.yml](docker-compose.yml) runs a single Apache Kafka node in **KRaft mode** (no ZooKeeper; it is
both broker and controller):

| Setting | Value | Why |
|---|---|---|
| Listeners | `INTERNAL://kafka:9092` (Docker network), `EXTERNAL://localhost:29092` (host), `CONTROLLER://:9093` | The .NET apps on the host use `localhost:29092`; Kafka UI uses `kafka:9092` |
| `auto.create.topics.enable` | `false` | Topics are created explicitly with the configured settings |
| `offsets.topic.replication.factor` etc. | 1 | Single broker |
| Host port | `KAFKA_HOST_PORT` in `.env` (default 29092) | If you change it, also change `Kafka:BootstrapServers` in both apps |

**Topics** (both are created by the applications, idempotently, with retries while Kafka is unreachable):

| Topic | Created by | Partitions | Replication | Retention | Purpose |
|---|---|---|---|---|---|
| `messages` | Publisher at startup | 3 | 1 | 7 days | Messages, key = sender |
| `messages.dlt` | Consumer at startup | 1 | 1 | 14 days | Poison messages with failure headers |

Data lives in the Kafka container. It survives `docker compose stop`/`start` and `docker stop`/`start`, but
`docker compose down` deletes it. Useful commands (run inside the container, so no local Kafka installation is
needed):

```powershell
docker exec kafka-messaging-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
docker exec kafka-messaging-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic messages
docker exec kafka-messaging-kafka /opt/kafka/bin/kafka-configs.sh --bootstrap-server localhost:9092 --describe --entity-type topics --entity-name messages
```

## 5. SQL Server setup

`docker compose up -d` starts SQL Server 2022 (Developer edition) on `localhost,14333` and runs the `db-init` job,
which executes the scripts in [database/](database/) in this order:

1. [CreateDatabases.sql](database/CreateDatabases.sql): `MessagesDb` (application) and `MessagesDb_Test` (separate test database).
2. [CreateMessagesTable.sql](database/CreateMessagesTable.sql): `dbo.Messages` with the unique `MessageId`
   constraint, CHECK constraints and indexes, run against both databases.
3. [CreateAppLogin.sql](database/CreateAppLogin.sql): the least-privilege login `messaging_app` (SELECT and INSERT
   on `dbo.Messages` only), with the password `MESSAGING_APP_DB_PASSWORD` from `.env`.

All scripts are re-runnable (`IF NOT EXISTS` checks), so you can run them again at any time:

```powershell
docker compose run --rm db-init          # or run them yourself:
sqlcmd -S localhost,14333 -U sa -C -b -i database/CreateDatabases.sql
sqlcmd -S localhost,14333 -U sa -C -b -d MessagesDb -i database/CreateMessagesTable.sql
sqlcmd -S localhost,14333 -U sa -C -b -v AppLoginPassword="<app-password>" -i database/CreateAppLogin.sql
```

**Using your own SQL Server instead** (for example a local SQL Server Express): run the three scripts against it
and point the consumer's connection string at it (see section 8).

The schema belongs to the scripts; EF Core only maps to it (there are no migrations). The column sizes match the
message contract (`MessageContractLimits`), so the API never accepts a message the database cannot store.

## 6. Running the applications

| | Command | URL / notes |
|---|---|---|
| Publisher | `dotnet run --no-build --project src/Messaging.Publisher.Api --launch-profile http` | <http://localhost:5100> (`https` profile: <https://localhost:7100>, needs `dotnet dev-certs https --trust`) |
| Consumer | `dotnet run --no-build --project src/Messaging.Consumer.Worker` | Development environment: reads the connection string from user secrets |
| Second consumer | Run the same command in another terminal | Both instances share the 3 partitions (see section 10) |

Run `dotnet build` first, and again after every code change, pull or commit (the assembly version contains the
git commit, so a new commit rebuilds every project). Without `--no-build`, two `dotnet run` commands started at the
same time both compile the shared `Messaging.Contracts` project, and one of them fails with error CS2012 ("being
used by another process").

Start order does not matter. The publisher starts while Kafka is down and creates the topic once it can reach
Kafka. The consumer waits for the topic and creates the dead-letter topic. In Development, logs go to the console
and to `logs/publisher-YYYYMMDD.log` and `logs/consumer-YYYYMMDD.log`, relative to the working directory; with
`dotnet run --project` that is the project folder (for example `src/Messaging.Consumer.Worker/logs/`). Stop
an application with **Ctrl+C**: the consumer finishes its current message, commits it and leaves the group.

**Secrets:** the consumer's connection string is not stored in any tracked file. Supply it with user secrets (done
by `Initialize-LocalEnvironment.ps1`) or an environment variable:

```powershell
dotnet user-secrets set "ConnectionStrings:MessagesDb" "Server=localhost,14333;Database=MessagesDb;User Id=messaging_app;Password=<app-password>;Encrypt=True;TrustServerCertificate=True;Connect Timeout=5" --project src/Messaging.Consumer.Worker
# or, for Docker/CI:  $env:ConnectionStrings__MessagesDb = "..."
```

`TrustServerCertificate=True` is for the local container only; use a trusted certificate elsewhere. If the
setting is missing or malformed, the consumer stops at startup with a clear message (without echoing the value).

## 7. API reference and sample requests

### `POST /api/messages`

Request (`Content-Type: application/json`):

```json
{ "content": "Order 1234 has been placed", "sender": "order-service" }
```

| Field | Rules |
|---|---|
| `content` | Required; not empty or whitespace; at most `MessageValidation:MaxContentLength` (4000) characters, otherwise **413** |
| `sender` | Required; 1-100 characters; becomes the Kafka message key |

Optional headers:

| Header | Purpose |
|---|---|
| `X-Correlation-ID` | 1-100 visible ASCII characters; echoed in the response, sent as the Kafka header `correlation-id` and stored in `dbo.Messages.CorrelationId`. Generated when missing. |
| `Idempotency-Key` | 1-100 visible ASCII characters. A repeated request with the same key returns the original result (`Idempotent-Replayed: true`) instead of publishing again; a different payload with the same key returns **422**. The `messageId` is derived from sender + key, so even a retry after a 503 is stored only once. |

Success, **202 Accepted** (Kafka has stored the message; the consumer stores it in SQL Server asynchronously):

```json
{ "messageId": "6f1c2a8e-3b4d-4c5e-9f10-2a3b4c5d6e7f", "topic": "messages", "partition": 1, "offset": 42, "status": "Published" }
```

Errors are RFC 7807 problem details (`application/problem+json`) with `traceId` and `correlationId`, never stack
traces:

| Status | When |
|---|---|
| 202 | Published and acknowledged by Kafka (`acks=all`) |
| 400 | Validation failure, missing field, wrong type, malformed JSON, empty body, invalid `Idempotency-Key` |
| 405 | Wrong HTTP method (for example `GET /api/messages`) |
| 413 | Content longer than 4000 characters, request body above 64 KB (Kestrel limit), or serialized message above `Kafka:Producer:MessageMaxBytes` |
| 415 | Content type other than JSON |
| 422 | `Idempotency-Key` reused with a different payload |
| 503 | Kafka unavailable or no acknowledgement within `Kafka:Producer:MessageTimeoutMs` (10 s); `Retry-After: 5` |
| 500 | Unexpected error (details only in the logs, findable by correlation ID) |

Example of a 400 response:

```json
{
  "type": "https://tools.ietf.org/html/rfc9110#section-15.5.1",
  "title": "One or more validation errors occurred.",
  "status": 400,
  "errors": { "content": ["The content field is required and must not be empty or whitespace."] },
  "traceId": "00-…",
  "correlationId": "4da3419a-…"
}
```

### `GET /health`

Returns 200 `Healthy` when Kafka is reachable and the topic exists, otherwise 503 `Unhealthy`:

```json
{ "status": "Healthy", "totalDurationMs": 19, "checks": [ { "name": "kafka", "status": "Healthy", "description": "Kafka is reachable; topic 'messages' has 3 partitions.", "durationMs": 16.5 } ] }
```

### Sample requests

* [postman/KafkaMessaging.postman_collection.json](postman/KafkaMessaging.postman_collection.json): a Postman
  collection with 22 requests in 4 folders (health and OpenAPI, valid messages, invalid requests, `Idempotency-Key`)
  and 60 automated assertions, including a collection-level check that every error is problem details with a
  correlation ID. In Postman: **Import** the file, then **Run collection** (keep the folder order). From the command
  line, with Node.js: `npx newman run postman/KafkaMessaging.postman_collection.json` (Windows PowerShell:
  `npx.cmd`). The URL is the `baseUrl` collection variable (`http://localhost:5100`). A run publishes 10 messages.
* [src/Messaging.Publisher.Api/Messaging.Publisher.Api.http](src/Messaging.Publisher.Api/Messaging.Publisher.Api.http)
  covers every status code (VS Code REST Client or Visual Studio).
* Swagger UI at `/swagger` and the OpenAPI document at `/openapi/v1.json` (Development). **Try it out** pre-fills a
  valid example body and offers the optional `Idempotency-Key` and `X-Correlation-ID` headers.
* curl (bash):

```bash
curl -i -X POST http://localhost:5100/api/messages \
  -H "Content-Type: application/json" -H "X-Correlation-ID: demo-001" -H "Idempotency-Key: order-1234-placed" \
  -d '{"content":"Order 1234 has been placed","sender":"order-service"}'
```

In Windows PowerShell 5.1, prefer `Invoke-RestMethod` (section 3): `curl.exe` loses the inner quotes of inline JSON.

## 8. Configuration reference

Settings come from `appsettings.json`, then `appsettings.{Environment}.json`, user secrets (Development),
environment variables (`Section__Key`, for example `Kafka__BootstrapServers`) and command-line arguments. Every
option class is validated at startup (`ValidateDataAnnotations` + `ValidateOnStart` plus cross-field rules), so an
invalid value stops the application immediately with a message that names the key.

### Publisher ([appsettings.json](src/Messaging.Publisher.Api/appsettings.json))

| Key | Default | Meaning |
|---|---|---|
| `Kafka:BootstrapServers` | `localhost:29092` | Broker list |
| `Kafka:ClientId` | `messaging-publisher-api` | Client ID shown in broker logs |
| `Kafka:Topic:Name` | `messages` | Topic to publish to |
| `Kafka:Topic:Partitions` / `ReplicationFactor` | `3` / `1` | Used when the topic is created |
| `Kafka:Topic:RetentionMs` | `604800000` (7 days) | Topic `retention.ms` |
| `Kafka:Topic:MaxMessageBytes` | `1048588` | Topic `max.message.bytes` (≥ producer limit) |
| `Kafka:Topic:CreateOnStartup` | `true` | Create the topic in the background (retries with backoff) |
| `Kafka:Producer:Acks` | `All` | Must be `All` with idempotence |
| `Kafka:Producer:EnableIdempotence` | `true` | No duplicates or reordering from producer retries |
| `Kafka:Producer:MessageTimeoutMs` | `10000` | Delivery timeout; after it the API returns 503 |
| `Kafka:Producer:RequestTimeoutMs` | `5000` | Per-request timeout (≤ MessageTimeoutMs) |
| `Kafka:Producer:LingerMs` | `5` | Batching delay |
| `Kafka:Producer:MessageMaxBytes` | `1000000` | Serialized message limit (413 above) |
| `Kafka:Producer:FlushTimeoutMs` | `10000` | Wait for pending deliveries on shutdown |
| `Kafka:Admin:RequestTimeoutMs` | `10000` | Topic creation timeout |
| `Kafka:Admin:RetryInitialDelayMs` / `RetryMaxDelayMs` | `1000` / `30000` | Topic creation retry backoff |
| `Kafka:Admin:HealthCheckTimeoutMs` | `3000` | `/health` metadata timeout |
| `Kafka:Admin:TopicCheckIntervalMs` | `30000` | How often the topic is verified and recreated if it disappeared (for example after `docker compose down` / `up`) |
| `MessageValidation:MaxContentLength` | `4000` | 1-4000 (database column size) |
| `MessageValidation:MaxRequestBodyBytes` | `65536` | Kestrel request body limit |
| `Idempotency:Enabled` / `ExpirationMinutes` / `MaxKeyLength` | `true` / `60` / `100` | `Idempotency-Key` support |
| `FileLogging:Enabled` / `Path` | `false` (`true` in Development) / `logs/publisher-.log` | Rolling daily log file |
| `Serilog:MinimumLevel` | `Information` (Microsoft: Warning) | Log levels |

### Consumer ([appsettings.json](src/Messaging.Consumer.Worker/appsettings.json))

| Key | Default | Meaning |
|---|---|---|
| `ConnectionStrings:MessagesDb` | — (secret) | User secrets or `ConnectionStrings__MessagesDb`; template in [appsettings.Example.json](src/Messaging.Consumer.Worker/appsettings.Example.json) |
| `Database:CommandTimeoutSeconds` | `30` | SQL command timeout |
| `Kafka:BootstrapServers` | `localhost:29092` | Broker list |
| `Kafka:ClientId` | `messaging-consumer-worker` | Client ID |
| `Kafka:Topic` | `messages` | Topic to consume |
| `Kafka:GroupId` | `messages-consumer` | Consumer group |
| `Kafka:AutoOffsetReset` | `Earliest` | Start position for a group without committed offsets |
| `Kafka:SessionTimeoutMs` | `45000` | Heartbeat session timeout |
| `Kafka:MaxPollIntervalMs` | `300000` | Max time between polls (≥ session timeout) |
| `Kafka:PollTimeoutMs` | `1000` | `Consume()` timeout per loop iteration |
| `Kafka:TopicMetadataRefreshIntervalMs` | `30000` | How fast a newly created topic is noticed |
| `Kafka:DeadLetter:Topic` | `messages.dlt` | Dead-letter topic (must differ from `Kafka:Topic`) |
| `Kafka:DeadLetter:Partitions` / `ReplicationFactor` / `RetentionMs` | `1` / `1` / `1209600000` | Used when the DLT is created |
| `Kafka:DeadLetter:MessageTimeoutMs` | `10000` | DLT delivery timeout |
| `Processing:MaxAttemptsForUnexpectedErrors` | `3` | Then the message is dead-lettered |
| `Processing:RetryInitialDelayMs` / `RetryMaxDelayMs` | `500` / `30000` | Exponential backoff for transient failures (max < MaxPollIntervalMs) |
| `Processing:RetryJitterFactor` | `0.2` | ±20 % random spread |
| `Processing:HeartbeatIntervalSeconds` | `60` (30 in Development) | Heartbeat log with counters and lag |
| `Processing:ConsumerRecreateDelayMs` | `5000` | Delay before recreating the consumer after a fatal error |
| `FileLogging:Enabled` / `Path` | `false` (`true` in Development) / `logs/consumer-.log` | Rolling daily log file |

Test configuration: `appsettings.Test.json` (shorter timeouts) plus per-test overrides; the integration tests use
the separate `MessagesDb_Test` database and a unique topic and consumer group per test.

`.env` (docker compose only): `MSSQL_SA_PASSWORD`, `MESSAGING_APP_DB_PASSWORD`, `KAFKA_HOST_PORT` (29092),
`MSSQL_HOST_PORT` (14333), `KAFKA_UI_PORT` (8088), `KAFKA_IMAGE_TAG` (3.9.0).

## 9. Design decisions

Summary (details and diagrams in [docs/Architecture.md](docs/Architecture.md)):

* **Topic and partitions:** `messages` with 3 partitions, so 3 consumer instances can work in parallel and
  partitioning is visible. The key is `sender`, which keeps each sender's messages ordered; keying by `messageId`
  would spread load more evenly but lose that ordering.
* **Reliable publishing:** idempotent producer with `acks=all`; the API answers 202 only after the delivery report.
  The delivery timeout is 10 s (not librdkafka's 5 minutes), so callers get a fast 503. One producer instance is
  shared (it is thread-safe) and flushed on shutdown.
* **Offset management:** auto-commit is off; the consumer commits synchronously, per message, after the message
  is stored, recognized as a duplicate or dead-lettered. On a transient failure the partition is rewound with
  `Seek`, so a failed message can never be skipped (committing a later offset would implicitly commit it). The
  loop keeps polling between retries, so a long database outage does not remove the consumer from its group.
* **Duplicate prevention:** at-least-once delivery plus an idempotent insert gives effectively-once processing.
  `UQ_Messages_MessageId` turns redeliveries (crash before commit, rebalances, offset resets, replays) into no-ops.
  `Idempotency-Key` makes client retries safe end to end through the deterministic UUIDv5 message ID.
* **Error handling:** transient failures (SQL Server/Kafka down, timeouts, deadlocks) are retried forever with
  exponential backoff and jitter. Permanent ones (malformed JSON, failed validation, constraint errors) go to
  `messages.dlt` with the original payload and failure headers. Unexpected exceptions are retried 3 times, then
  dead-lettered. Fatal Kafka errors recreate the consumer. Nothing stops the worker host.
* **Separation and DI:** the controller, validator, application service and Kafka infrastructure are separate in
  the publisher; the worker, pipeline, processor and repository are separate in the consumer. Each part sits
  behind an interface with the right lifetime, and the scoped `DbContext` is created per message through
  `IServiceScopeFactory`.
* **Configuration:** strongly typed options with startup validation; no secrets in tracked files; local secrets
  live in user secrets and `.env`.
* **Logging:** Serilog structured logging with correlation ID, topic, partition, offset and message ID in every
  relevant entry; console + rolling file; librdkafka logs are routed into the same pipeline; secrets are never
  logged (verified by tests).

## 10. Verifying the flow

```powershell
# Consumer group: offsets, log-end offsets, lag, member per partition
docker exec kafka-messaging-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group messages-consumer
docker exec kafka-messaging-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group messages-consumer --members --verbose

# Messages on the topic (key, headers) and in the dead-letter topic
docker exec kafka-messaging-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic messages --from-beginning --property print.key=true --property print.headers=true --timeout-ms 5000
docker exec kafka-messaging-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic messages.dlt --from-beginning --property print.headers=true --timeout-ms 5000

# Inject a raw (for example malformed) record, as key|value
docker exec -i kafka-messaging-kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic messages --property parse.key=true --property "key.separator=|"

# Rows in SQL Server (you are prompted for the sa password from .env)
docker exec -it kafka-messaging-sqlserver /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -C -d MessagesDb -Q "SELECT TOP 10 Id, MessageId, Content, Sender, CorrelationId, KafkaPartition, KafkaOffset, ConsumedAtUtc FROM dbo.Messages ORDER BY Id DESC"

# Reprocess everything (stop the consumers first): the row count does not change
docker exec kafka-messaging-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group messages-consumer --topic messages --reset-offsets --to-earliest --execute
```

To see the failure handling, stop and start the containers while sending requests (`docker stop
kafka-messaging-sqlserver`, `docker stop kafka-messaging-kafka`). `scripts/Invoke-E2EScenarios.ps1` automates
these scenarios and records the results (section 11).

For a live demonstration, `scripts/Demo-Helpers.ps1` wraps these commands in short functions. Load it once per
terminal with `Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass -Force; . .\scripts\Demo-Helpers.ps1`
(note the leading dot). `Reset-Demo` then deletes both topics and the consumer group and empties `dbo.Messages`,
and it refuses to run while the publisher or a consumer is running.

## 11. Running the tests

| Suite | Command | Needs | What it covers |
|---|---|---|---|
| Unit + in-memory API + secret scan | `dotnet test --filter "Category!=Integration"` | nothing | Validation, publishing service, Kafka publisher (mocked producer), HTTP status codes and problem details, options validation, processor, offset/retry/DLT rules (mocked consumer), worker loop, backoff, failure classification, repository files contain no secrets |
| Integration and end-to-end | `dotnet test --filter "Category=Integration"` | Docker | Testcontainers starts Kafka (KRaft) and SQL Server, applies the SQL scripts and runs the real API and worker against them: constraints, duplicates, DB and Kafka outages, crashes, rebalances, ordering, DLT, offset reset, throughput |
| Everything | `dotnet test KafkaMessaging.slnx` | Docker | All of the above (about 4 minutes; the first run also pulls images) |
| End-to-end scenarios with real processes | `powershell -ExecutionPolicy Bypass -File scripts/Invoke-E2EScenarios.ps1` | `docker compose up -d`, `dotnet build`, no publisher or consumer running | Deletes and recreates the topics and empties `dbo.Messages` in the compose environment, then writes [docs/evidence/E2E-Scenarios.md](docs/evidence/E2E-Scenarios.md) and copies the logs (about 3 minutes) |
| Soak test (NFT-04) | `powershell -ExecutionPolicy Bypass -File scripts/Invoke-SoakTest.ps1` | `docker compose up -d`, `dotnet build`, no publisher or consumer running | Continuous traffic for 10 minutes (`-DurationMinutes 2` for a short run); writes [docs/evidence/Soak-Test.md](docs/evidence/Soak-Test.md) |
| Postman collection (API) | `npx newman run postman/KafkaMessaging.postman_collection.json` | `docker compose up -d`, the publisher running, Node.js | Status codes, response bodies, headers and problem details of every documented request (section 7) |
| Coverage and per-test results | see below | Docker | Writes [docs/coverage/SummaryGithub.md](docs/coverage/SummaryGithub.md) and [docs/evidence/Test-Results.md](docs/evidence/Test-Results.md) |

```powershell
Remove-Item -Recurse -Force TestResults -ErrorAction SilentlyContinue
dotnet test KafkaMessaging.slnx --collect:"XPlat Code Coverage" --logger trx --results-directory TestResults
dotnet tool restore
dotnet tool run reportgenerator -reports:"TestResults/**/coverage.cobertura.xml" -targetdir:docs/coverage -reporttypes:"MarkdownSummaryGithub" -classfilters:"-Program;-Messaging.Consumer.Worker.Program" -filefilters:"-*\obj\*;-*/obj/*"
powershell -ExecutionPolicy Bypass -File scripts/Export-TestResults.ps1
```

Add `Html` to `-reporttypes` for a browsable line-by-line report. Start-up code (`Program`) and source-generated
files are excluded from the coverage figures.

Tests follow Arrange-Act-Assert and the `Method_Scenario_ExpectedResult` naming convention. Asynchronous outcomes
are polled with a timeout (no fixed sleeps, except where a test must outlast a timeout on purpose). Every test
uses its own topic and consumer group, and the test database is truncated before each test. The mapping from test
case IDs to automated tests, with the results, is in [docs/TestCases.md](docs/TestCases.md).

## 12. Deliverables

| Assignment deliverable | Location |
|---|---|
| Publisher Web API source | [src/Messaging.Publisher.Api](src/Messaging.Publisher.Api) |
| Consumer Worker Service source | [src/Messaging.Consumer.Worker](src/Messaging.Consumer.Worker) |
| SQL script for the `Messages` table (+ databases, test database, login) | [database/](database/) |
| Unit and integration test projects | [tests/](tests/) |
| README | this file |
| Screenshots/logs of publishing, consumption, database insertion and failure scenarios | [docs/evidence/Screenshots.md](docs/evidence/Screenshots.md) (Swagger UI, Kafka UI, SQL row for one message), [docs/evidence/E2E-Scenarios.md](docs/evidence/E2E-Scenarios.md), [docs/evidence/logs/](docs/evidence/logs/) |
| Test case documentation (expected, actual, pass/fail) | [docs/TestCases.md](docs/TestCases.md) |
| Test results and coverage report | [docs/TestCases.md](docs/TestCases.md#test-run-summary), [docs/evidence/Test-Results.md](docs/evidence/Test-Results.md) (every automated test with its outcome), [docs/coverage/](docs/coverage/) |
| docker-compose (Kafka KRaft, SQL Server, Kafka UI) | [docker-compose.yml](docker-compose.yml) |
| Sample requests and Postman collection for API testing | [postman/KafkaMessaging.postman_collection.json](postman/KafkaMessaging.postman_collection.json), [Messaging.Publisher.Api.http](src/Messaging.Publisher.Api/Messaging.Publisher.Api.http), Swagger UI |
| Architecture and sequence diagrams | [docs/Architecture.md](docs/Architecture.md) |
| Technical research document (Kafka vs RabbitMQ, database fundamentals and selection, Redis, Elasticsearch) | [docs/TechnicalResearch.md](docs/TechnicalResearch.md) |
| Concept document (Task 4) | [docs/Concepts.md](docs/Concepts.md) |
| Configuration templates without secrets | [.env.example](.env.example), [appsettings.Example.json](src/Messaging.Consumer.Worker/appsettings.Example.json) |

## 13. Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `running scripts is disabled on this system` | Windows execution policy: run scripts with `powershell -ExecutionPolicy Bypass -File ...` (affects only that process) |
| `error CS2012: Cannot open '...Messaging.Contracts.dll' for writing` | Two `dotnet run` commands built at the same time. Run `dotnet build`, then start the apps with `dotnet run --no-build` (section 6) |
| `docker compose up` fails with "Set MSSQL_SA_PASSWORD in .env" | Create `.env` (`Initialize-LocalEnvironment.ps1` or copy `.env.example`) |
| SQL Server container exits immediately | Password does not meet the SQL Server policy (8+ characters from 3 of 4 classes), or Docker has less than 2 GB of memory. `docker logs kafka-messaging-sqlserver` |
| Login fails after changing passwords in `.env` | The `sa` password is stored in the data volume: `docker compose down -v`, then `docker compose up -d` (deletes the data) |
| Consumer stops: "ConnectionStrings:MessagesDb is required" | User secrets are only loaded in the Development environment (`dotnet run` sets it through launchSettings). Otherwise set `ConnectionStrings__MessagesDb` |
| Apps cannot connect to Kafka / `Connect to ipv4#127.0.0.1:29092 failed` | Kafka is not running or the port differs: `docker compose ps`; `KAFKA_HOST_PORT` and `Kafka:BootstrapServers` must match. From another container use `kafka:9092` |
| Port already in use (29092, 14333, 8088, 5100) | Change the port in `.env` (and `Kafka:BootstrapServers` / the connection string) or in `launchSettings.json` |
| API returns 503 | Kafka is unreachable or the topic is still being created; check `GET /health` and the publisher log |
| Consumer logs "Topic messages does not exist yet" | The publisher has not created the topic yet (start it, or check its log); the consumer picks the topic up within `TopicMetadataRefreshIntervalMs` |
| A restarted consumer waits about 45 s before consuming | The previous instance was killed (no clean leave), so its session must expire (`Kafka:SessionTimeoutMs`); Ctrl+C avoids this |
| HTTPS certificate errors | `dotnet dev-certs https --trust`, or use the `http` profile |
| Integration tests fail to start containers | Docker must be running; the first run pulls about 2.5 GB of images |

## 14. Known limitations and assumptions

* **Single broker, replication factor 1:** fine for local development, not highly available. Production would use
  3+ brokers, replication factor 3, `min.insync.replicas=2`, and SASL/SSL (`SecurityProtocol=SaslSsl`,
  `SaslMechanism`, credentials from a secret store) instead of PLAINTEXT.
* **Throughput:** one synchronous commit and one INSERT per message, about 150 messages/s per consumer instance
  in the measurements. Batching inserts and commits (or `StoreOffset` with auto-commit) would trade a larger
  reprocessing window for throughput.
* **Request latency on Windows with Docker Desktop:** a `POST /api/messages` takes about 45–60 ms locally, almost
  all of it waiting for the Kafka acknowledgement. Measured with a standalone producer: values up to 100 bytes are
  acknowledged in under 1 ms, but realistic messages (about 170 bytes) need about 44 ms. Inside the Kafka container,
  the same produce takes 2 ms (p50). The extra ~40 ms therefore comes from the local path between librdkafka on
  Windows and the broker behind Docker Desktop's port forwarding, not from the application or the broker
  (`socket.nagle.disable`, compression and buffer settings make no difference). `linger.ms=5` adds up to about
  15 ms on Windows because of its timer resolution. The latency limits a single sequential client to about 15
  requests/s but not concurrent clients; the soak test uses up to 8 concurrent requests.
* **Idempotency-Key cache** is in memory per publisher instance: a replay on another instance publishes again.
  It still produces the same `messageId`, which the consumer deduplicates. Redis as the HybridCache L2 would
  share the keys.
* **Ordering** is guaranteed per sender (partition) only. Increasing the partition count later changes which
  partition a sender maps to.
* **Retention:** a consumer group that is offline for longer than the 7-day retention loses the deleted messages.
* **Dead-lettered messages** must be replayed manually (for example with the console producer); no replay tool is
  included.
* **Not included (optional in the assignment):** API authentication and rate limiting, Dockerfiles for the
  applications, a CI pipeline, and the Redis/Elasticsearch extension (its design is in
  [docs/Concepts.md](docs/Concepts.md#8-optional-extension-designed-not-implemented)).
* **HTTPS:** HSTS and HTTPS redirection are enabled in Production only; locally the `http` profile is used for
  convenience (the `https` profile is available).
