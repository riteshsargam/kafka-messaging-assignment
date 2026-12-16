# Test cases and results

Every test case from the assignment (IDs `PUB-*`, `CON-*`, `DB-*`, `INT-*`, `NFT-*`), the automated tests and
evidence that cover it, the actual result and the status.

**Levels:** U = unit test (no infrastructure) · I = integration test (in-memory API host and/or real Kafka and
SQL Server started by Testcontainers) · E2E = the real applications as separate processes against the docker
compose environment (`scripts/Invoke-E2EScenarios.ps1`, see [evidence/E2E-Scenarios.md](evidence/E2E-Scenarios.md)) ·
M = manual or scripted verification. **Priority:** P1 = critical (must pass), P2 = important, P3 = optional.

Test class abbreviations: **Validator** = `PublishMessageRequestValidatorTests`, **Service** = `MessagePublishingServiceTests`,
**Idem** = `HybridCacheIdempotencyStoreTests`, **KafkaPub** = `KafkaMessagePublisherTests`, **Api** = `MessagesApiTests`,
**Map** = `ErrorMappingAndCorrelationTests`, **PubOpt** = `PublisherOptionsValidationTests`, **PubKafka** = `PublisherKafkaTests`,
**Proc** = `MessageProcessorTests`, **Pipe** = `MessageHandlingPipelineTests`, **Commit** = `OffsetCommitterTests`,
**Dlt** = `KafkaDeadLetterPublisherTests`, **Res** = `ResilienceTests`, **Worker** = `MessageConsumerWorkerTests`,
**ConOpt** = `ConsumerOptionsValidationTests`, **ConInt** = `ConsumerKafkaSqlTests`, **Db** = `MessagesTableTests`,
**E2E** = `EndToEndTests`, **Secrets** = `RepositorySecretsTests` / `LogSecretsTests`.

## Test run summary

| Suite | Project | Tests | Passed | Failed | Duration |
|---|---|---|---|---|---|
| Publisher unit + in-memory API | `Messaging.Publisher.UnitTests` | 99 | 99 | 0 | 2 s |
| Consumer unit | `Messaging.Consumer.UnitTests` | 94 | 94 | 0 | 1 s |
| Integration + end-to-end (Testcontainers: Kafka 3.9 KRaft, SQL Server 2022) | `Messaging.IntegrationTests` (`Category=Integration`) | 71 | 71 | 0 | 3.1 min (with the secret scan) |
| Secret scanning | `Messaging.IntegrationTests` (`Category=Security`) | 2 | 2 | 0 | |
| **Total automated** | | **266** | **266** | **0** | |
| E2E scenarios with real processes | `scripts/Invoke-E2EScenarios.ps1` | 15 scenarios | 15 ([evidence](evidence/E2E-Scenarios.md)) | 0 | 2.9 min |
| Soak test (NFT-04) | `scripts/Invoke-SoakTest.ps1` | 1 | 1 ([evidence](evidence/Soak-Test.md)) | 0 | 10 min |
| API tests with Postman (Newman) | [`postman/KafkaMessaging.postman_collection.json`](../postman/KafkaMessaging.postman_collection.json) | 22 requests, 60 assertions | 60 assertions | 0 | 2.5 s |

Durations as reported by `dotnet test` for the final run on 2026-12-16; every individual test with its outcome is
listed in [evidence/Test-Results.md](evidence/Test-Results.md). All 36 P1 (critical) test cases pass. Line coverage
is 91.3% (see [Coverage](#coverage)).

Execution steps:

```powershell
dotnet test --filter "Category!=Integration"                 # unit, in-memory API and secret-scan tests (no Docker)
dotnet test --filter "Category=Integration"                  # Testcontainers integration and end-to-end tests (Docker)
docker compose up -d; dotnet build
powershell -ExecutionPolicy Bypass -File scripts/Invoke-E2EScenarios.ps1   # E2E scenarios with real processes
powershell -ExecutionPolicy Bypass -File scripts/Invoke-SoakTest.ps1       # soak test
powershell -ExecutionPolicy Bypass -File scripts/Export-TestResults.ps1    # after dotnet test --logger trx: evidence/Test-Results.md
npx newman run postman/KafkaMessaging.postman_collection.json              # Postman collection (publisher running; npx.cmd in Windows PowerShell)
```

### Preconditions, steps and test data per level

| Level | Preconditions | Steps (performed by the test) | Test data |
|---|---|---|---|
| U | None (Kafka, SQL Server and HTTP are mocked or in memory) | Arrange the mocks, call the unit under test, assert the result, calls and logs | Built in the test (`TestRecords`, inline JSON, `InlineData`/`MemberData`) |
| I (in-memory API) | None | `WebApplicationFactory` starts the real API pipeline with a mocked `IMessagePublisher`; send HTTP requests; assert status, headers and problem details | Inline JSON bodies and headers |
| I (Testcontainers) | Docker running | The fixture starts Kafka and SQL Server, runs the SQL scripts (test database `MessagesDb_Test`, login `messaging_app`); each test creates its own topic and consumer group, truncates `dbo.Messages`, starts the real consumer (`ConsumerHost`) and/or API (`PublisherApplication`), injects failures (`docker pause`, database `OFFLINE`, crash simulations) and polls Kafka offsets and database rows until the expected state is reached | Generated `MessagePublishedEvent`s with unique IDs; raw byte payloads for poison messages |
| E2E | `docker compose up -d`, `Initialize-LocalEnvironment.ps1`, `dotnet build` | The script resets the topics, the group and the table, starts both applications as processes, sends HTTP requests, uses `docker stop`/`start`, `Stop-Process -Force` and the Kafka CLI, and records responses, SQL results, CLI output and logs | Requests and raw records listed in the evidence document |

---

## A. Publisher application

| ID | Scenario | Expected result | Level | Prio | Automated tests / evidence | Actual result | Status |
|---|---|---|---|---|---|---|---|
| PUB-01 | Valid message | 202 with messageId, topic, partition, offset; message on the topic | U, I, E2E | P1 | Api.PostMessage_ValidRequest_Returns202WithPublishResult; KafkaPub.PublishAsync_ValidMessage_ProducesToConfiguredTopicAndReturnsPosition; PubKafka.PostMessages_RealKafka_AreWrittenToConfiguredTopicWithKeyHeadersAndContractPayload; E2E scenario PUB-01 | 202 `{"messageId":…,"topic":"messages","partition":1,"offset":0,"status":"Published"}`; the record is on the topic at the returned partition and offset | PASS |
| PUB-02 | Empty, null or whitespace-only message | 400 with a field error; nothing published | U, I, E2E | P1 | Validator.Validate_EmptyNullOrWhitespaceContent_ReturnsContentError (4 cases); Api.PostMessage_EmptyOrNullContent_Returns400WithContentError (5 cases); E2E | 400 `application/problem+json` with `errors.content`; publisher never called | PASS |
| PUB-03 | Missing or invalid fields, wrong types, empty body, malformed JSON | 400 ValidationProblemDetails; nothing published | U, I, E2E | P1 | Api.PostMessage_MissingOrInvalidFields_Returns400ValidationProblem (10 cases: `{}`, no sender, empty sender, number content, array sender, truncated JSON, not JSON, `[]`, `null`, empty body); Validator.Validate_MissingSender_ReturnsSenderError; E2E | 400 with the failing field (`content`, `sender`, `$.content`, `$`, `body`) for every case | PASS |
| PUB-04 | Kafka connection failure | 503 within the timeout; logged; API keeps running | U, I, E2E | P1 | KafkaPub.PublishAsync_BrokerUnavailable_ThrowsMessagePublishExceptionAndLogsError; Api.PostMessage_KafkaUnavailable_Returns503ProblemDetailsWithRetryAfter; PubKafka.PostMessage_BrokerUnreachable_Returns503WithinTheDeliveryTimeoutAndApiStaysResponsive; E2E (`docker stop` Kafka) | 503 "Message broker unavailable" with `Retry-After`; ≈3 s with MessageTimeoutMs = 3000 in the test and ≈10 s with the default; the next request is answered too; error logged | PASS |
| PUB-05 | Topic validation | Published to the configured topic | U, I | P1 | KafkaPub.PublishAsync_ValidMessage_ProducesToConfiguredTopicAndReturnsPosition (topic `orders.messages` from options); PubKafka tests (unique topic per test from configuration) | Records are only on the configured topic | PASS |
| PUB-06 | Multiple messages (sequential) | All 202, unique IDs, all on the topic | I, E2E | P1 | Api.PostMessage_MultipleSequentialRequests_AllAcceptedWithUniqueIds (20); PubKafka.PostMessages_RealKafka_… (5 records verified); E2E (20 messages) | All accepted; IDs distinct; every message on the topic and in the database | PASS |
| PUB-07 | Message larger than the limit | 413; nothing published | U, I, E2E | P1 | Validator.Validate_ContentOneCharacterAboveLimit_ReturnsPayloadTooLarge; Api.PostMessage_ContentAboveConfiguredLimit_Returns413; Api.PostMessage_SerializedMessageAboveKafkaLimit_Returns413; KafkaPub.PublishAsync_SerializedMessageAboveLimit_ThrowsWithoutProducing; KafkaPub.PublishAsync_BrokerRejectsSize_ThrowsMessageTooLargeException; E2E (4001 characters, 70 KB body) | 413 "Message too large" (content above 4000 characters) and "Request body too large" (Kestrel, above 64 KB); producer not called | PASS |
| PUB-08 | API response codes and bodies | Codes as documented; ProblemDetails; no stack traces | I, E2E | P1 | All Api tests assert status and `application/problem+json`; Api.PostMessage_UnexpectedException_Returns500WithoutInternalDetails; Map.Map_* (4 tests); Api.GetOpenApiDocument_PublishOperation_DescribesRequiredExampleBodyAndBothHeaders; E2E | 202/400/405/413/415/422/500/503 as documented; every error has `type`, `title`, `status`, `traceId`, `correlationId`; no stack traces; the OpenAPI document marks the body as required, gives a valid example and describes both optional headers | PASS |
| PUB-09 | Size boundary | At the limit → 202; limit + 1 → 413 | U, I, E2E | P2 | Validator.Validate_ContentAtConfiguredLimit_ReturnsSuccess / …OneCharacterAboveLimit…; Api.PostMessage_ContentExactlyAtConfiguredLimit_Returns202; E2E | 4000 → 202 (stored in full), 4001 → 413 | PASS |
| PUB-10 | Unsupported content type | 415 | I, E2E | P3 | Api.PostMessage_NonJsonContentType_Returns415 (text/plain, application/xml); E2E | 415 | PASS |
| PUB-11 | Wrong HTTP method | 405 | I, E2E | P3 | Api.Messages_UnsupportedHttpMethod_Returns405 (GET, PUT, DELETE); E2E | 405 with ProblemDetails | PASS |
| PUB-12 | Unicode, emoji, special characters, HTML/script, SQL-like text | 202; content unchanged | U, I | P2 | Api.PostMessage_UnicodeAndSpecialCharacters_PublishesContentUnchanged (7 cases); KafkaPub.PublishAsync_ValidMessage_WritesContractJsonPayload; E2E.DataIntegrity_SpecialContent_IsStoredExactlyAsSent | Content arrives unchanged (Hindi, Chinese, emoji, quotes, backslashes, `<script>`, `'; DROP TABLE`) | PASS |
| PUB-13 | Unique messageId per request | Distinct, non-empty GUIDs | U | P1 | Service.PublishAsync_ManyCommands_GeneratesUniqueMessageIds (100); Api.PostMessage_FiftyConcurrentRequests_AllAcceptedWithUniqueIds; Service.DeterministicMessageId_SameInputs_ReturnsSameVersion5Guid | All distinct; keyed requests get a stable UUIDv5 | PASS |
| PUB-14 | Message key and partitioning | Same key → same partition; keys spread | U, I, E2E | P2 | KafkaPub.PublishAsync_ValidMessage_UsesSenderAsKey; PubKafka.PostMessages_SameSender_AlwaysLandOnTheSamePartitionWhileSendersSpread; E2E (partition distribution query) | One partition for 10 messages of one sender; 30 senders spread over several partitions | PASS |
| PUB-15 | Payload and headers | JSON has every contract field; correlation-id header | U, I | P2 | KafkaPub.PublishAsync_ValidMessage_WritesContractJsonPayload / …AddsCorrelationAndMessageIdHeaders; Api.PostMessage_WithCorrelationIdHeader_EchoesItAndForwardsItToKafka / …WithoutCorrelationIdHeader_GeneratesOne; PubKafka real-Kafka headers | messageId, content, sender, createdAtUtc, schemaVersion; headers correlation-id, message-id, content-type, schema-version | PASS |
| PUB-16 | 50 concurrent requests | All succeed, unique IDs | I | P2 | Api.PostMessage_FiftyConcurrentRequests_AllAcceptedWithUniqueIds; PubKafka.PostMessages_FiftyConcurrentRequests_AllAcceptedAndWrittenOnce | 50 × 202, 50 distinct IDs, exactly 50 records on the topic | PASS |
| PUB-17 | Topic creation at startup | Configured partitions and RF; existing topic is not an error | I, E2E | P1 | PubKafka.Startup_NewTopic_IsCreatedWithConfiguredPartitionsReplicationAndRetention; PubKafka.Startup_TopicAlreadyExists_IsTreatedAsSuccess; E2E (`kafka-topics --describe`) | 3 partitions, RF 1, retention.ms and max.message.bytes as configured; a second start returns AlreadyExists and the API is healthy | PASS |
| PUB-18 | Startup while Kafka is unavailable | API starts; 503; health Unhealthy | I, E2E | P2 | PubKafka.Startup_WhileKafkaIsDown_ApiStartsAndRecoversWithoutRestart; PubKafka.PostMessage_BrokerUnreachable_…; E2E | Host started with the broker paused; POST → 503; `/health` → 503 | PASS |
| PUB-19 | Kafka recovery | Publishing succeeds without restarting the API | I, E2E | P2 | Same test (after the broker resumes); E2E (`docker start` Kafka) | The topic is created by the retry loop, health turns 200 and POST → 202 without a restart | PASS |
| PUB-20 | Missing or invalid configuration | Fails fast at startup | U | P2 | PubOpt (10 invalid cases: empty bootstrap servers, empty or invalid topic name, 0 partitions, delivery timeout too small, idempotence without acks=all, producer limit above topic limit, delivery timeout not above linger, admin retry max delay below initial delay, content limit above 4000; plus valid binding) | `OptionsValidationException` naming the key | PASS |
| PUB-21 | Unexpected exception | 500 ProblemDetails; logged; no internals | U, I | P2 | Api.PostMessage_UnexpectedException_Returns500WithoutInternalDetails; Map.Map_UnexpectedException_Returns500WithoutInternalDetails | 500 "Unexpected error"; the exception text is not in the body; it is logged | PASS |
| PUB-22 | Logging | Success logs messageId, topic, partition, offset; failures with exception; no secrets | U | P2 | KafkaPub.PublishAsync_Success_LogsMessageIdTopicPartitionAndOffset; KafkaPub.PublishAsync_BrokerUnavailable_…LogsError; [evidence logs](evidence/logs/) | Structured properties present; errors logged with the exception and correlation ID | PASS |
| PUB-23 | Health endpoint | Healthy when Kafka is reachable, otherwise Unhealthy | I, E2E | P3 | Api.GetHealth_KafkaUnreachable_Returns503Unhealthy; PubKafka.Startup_TopicAlreadyExists_IsTreatedAsSuccess (200); E2E | 200 Healthy ("topic 'messages' has 3 partitions") or 503 Unhealthy ("Kafka is unreachable") | PASS |
| PUB-24 | Idempotency-Key | A repeated request does not create a new message | U, I, E2E | P3 | Service (6 idempotency tests, including cache loss and the deterministic ID); Idem.GetOrPublishAsync_ConcurrentRequestsWithSameKey_PublishesExactlyOnce; Api (3 tests); E2E.KafkaDownWhileApiReceivesRequests_ClientRetryWithIdempotencyKeyStoresExactlyOneRow; E2E scenario PUB-24 | Replay returns the same messageId with `Idempotent-Replayed: true`; a different payload → 422; 20 parallel requests publish once; a retry after a 503 stores one row | PASS |
| PUB-25 | Graceful shutdown | Producer flushed | U, M | P3 | KafkaPub.Dispose_FlushesProducer | `Flush` is called when the container disposes the publisher on shutdown (Ctrl+C) | PASS |

## B. Consumer application

| ID | Scenario | Expected result | Level | Prio | Automated tests / evidence | Actual result | Status |
|---|---|---|---|---|---|---|---|
| CON-01 | Valid message consumption | Messages are received and processed | I, E2E | P1 | ConInt.ValidMessages_AreConsumedStoredWithKafkaPositionAndCommitted; E2E.PublishThroughApi_…; E2E scenario PUB-01 | Received and stored; lag 0 | PASS |
| CON-02 | Database insertion | One row with correct values | U, I | P1 | Proc.ProcessAsync_ValidMessage_StoresAllColumns; ConInt.ValidMessages_… | Every column matches the event and the delivery report | PASS |
| CON-03 | Deserialization | GUID, UTC dates and Unicode mapped correctly | U | P1 | Proc.ProcessAsync_PayloadWithOffsetTimestampAndUnicode_DeserializesCorrectly | `+05:30` converted to UTC; Unicode intact | PASS |
| CON-04 | Malformed message | Dead-lettered; no row; committed; next message processed; no crash | U, I, E2E | P1 | Proc.ProcessAsync_MalformedPayload_ReturnsInvalidWithoutTouchingDatabase (8 cases) + …InvalidUtf8Bytes…; Pipe.HandleAsync_InvalidMessage_DeadLettersBeforeCommitting; ConInt.PoisonMessages_GoToDeadLetterTopicWithDetailsAndLaterMessagesAreStillStored; E2E | Order of operations: process → dead-letter → commit; the valid message after the poison is stored | PASS |
| CON-05 | Kafka connection interruption | Reconnects and continues from the committed offset | I, E2E | P1 | ConInt.KafkaTemporarilyUnavailable_ConsumerReconnectsAndLosesNothing (broker paused 12 s, longer than the session timeout); E2E.TemporaryKafkaAndDatabaseOutages_…; E2E (`docker stop`/`start`) | All 6 messages stored once after recovery; no restart needed | PASS |
| CON-06 | Database connection failure | Retries with backoff; no commit; no loss; resumes | U, I, E2E | P1 | Pipe.HandleAsync_TransientDatabaseFailure_DoesNotCommitAndRewindsToSameOffset; Proc.ProcessAsync_DatabaseFailure_PropagatesExceptionToCaller; ConInt.DatabaseOffline_OffsetsAreNotCommittedAndEveryMessageIsStoredAfterRecovery; E2E.DatabaseFailureDuringFlow_NoMessageIsLost; E2E (`docker stop` SQL Server) | Committed offsets unchanged during the outage (lag = number of pending messages); everything stored once afterwards | PASS |
| CON-07 | Offset management | Commit only after a successful database transaction | U, I, E2E | P1 | Pipe.HandleAsync_StoredMessage_CommitsNextOffsetAfterProcessing (process → commit 43); Commit.Commit_Success_CommitsNextOffsetToRead; ConInt.DatabaseOffline_…; E2E (`kafka-consumer-groups --describe`) | Commits happen only after the insert; committed value = offset + 1 | PASS |
| CON-08 | Duplicate handling | One row; duplicate logged; offset committed | U, I, E2E | P1 | Pipe.HandleAsync_DuplicateMessage_CommitsOffsetAndLogsDuplicate; Proc.ProcessAsync_AlreadyStoredMessage_ReturnsDuplicate; ConInt.SameMessageDeliveredTwice_StoresOneRowAndCommitsBothOffsets; E2E | 1 row; "duplicate skipped" logged; both offsets committed | PASS |
| CON-09 | Consumer restart | Resumes from the committed offset; nothing skipped or reprocessed | I, E2E | P1 | ConInt.Restart_ResumesFromCommittedOffsetWithoutReprocessing; E2E.ConsumerStoppedWhileApiPublishes_…; E2E | The restarted instance stores only the 2 (or 3) pending messages; 0 duplicates | PASS |
| CON-10 | Multiple messages | All stored; row count equals published count | I, E2E | P1 | ConInt.ManyMessagesAcrossPartitions_AreAllStoredWithoutLossOrDuplicates (200 on 3 partitions); E2E.Throughput_… (1000); E2E (500-message burst) | Exact set of MessageIds stored | PASS |
| CON-11 | Valid JSON failing validation | Dead-lettered; no row; committed | U, I | P1 | Proc.ProcessAsync_ValidJsonFailingValidation_ReturnsInvalid (8 cases: empty GUID, blank/null/too long content, blank/too long sender, missing date, schema 2); ConInt.PoisonMessages_… | Reason names the field; no database call | PASS |
| CON-12 | Dead-letter record content | Original payload, reason, original topic/partition/offset | U, I, E2E | P2 | Dlt.PublishAsync_PoisonMessage_KeepsOriginalPayloadAndAddsFailureHeaders; ConInt.PoisonMessages_… (headers asserted on the real DLT); E2E (console consumer output) | Byte-identical value and key; `dlt-reason`, `dlt-original-*`, `dlt-consumer-group`, correlation-id | PASS |
| CON-13 | Null or empty value | Handled per policy (dead-letter), logged, no crash | U, I | P2 | Proc.ProcessAsync_NullOrEmptyValue_ReturnsInvalid (2); Proc.ProcessAsync_JsonNullLiteral_ReturnsInvalid; ConInt.PoisonMessages_… (tombstone) | Dead-lettered with reason "null or empty" | PASS |
| CON-14 | Transient failure that recovers | Stored once; committed only after success | U, I | P2 | Pipe.HandleAsync_TransientFailuresThenSuccess_CommitsOnceAfterSuccessAndResetsBackoff; ConInt.DatabaseOffline_… | seek, seek, commit; backoff reset afterwards | PASS |
| CON-15 | No offset skipping after a failure | N+1 neither processed nor committed before N succeeds | U, I | P1 | Worker.Worker_FailedMessage_IsRetriedBeforeLaterMessagesAndNeverSkipped; Pipe (Seek on every failure path); ConInt.DatabaseOffline_… | Processed order 0, 1 (fail), 1, 2; commits 1, 2, 3 | PASS |
| CON-16 | Crash after insert, before commit | Redelivered; no duplicate row; then committed | I, E2E | P1 | ConInt.CrashAfterInsertBeforeCommit_RedeliveryIsDetectedAsDuplicate; E2E.ConsumerHardStoppedDuringBurst_…; E2E (process killed) | Redelivery detected as a duplicate (1 row, Duplicates = 1), offset committed; in the E2E kill the one message stored but not yet committed was redelivered and skipped as a duplicate (whether a kill lands in that gap is random) | PASS |
| CON-17 | Crash before insert | Stored exactly once after restart | I | P2 | ConInt.CrashBeforeInsert_MessageIsStoredExactlyOnceAfterRestart | Stored once (Stored = 1) | PASS |
| CON-18 | First start of a new group | Existing messages processed (Earliest) | I | P2 | ConInt.NewConsumerGroup_ProcessesMessagesPublishedBeforeItsFirstStart | All 3 earlier messages stored | PASS |
| CON-19 | Two instances, same group | Partitions split; each message once; failover without loss | I, E2E | P2 | ConInt.TwoInstancesInSameGroup_SharePartitionsStoreEveryMessageOnceAndFailOver; E2E (`--describe --members`) | Both instances own partitions and store messages (sum 60); after one stops, the other owns all 3; 90 distinct rows | PASS |
| CON-20 | Different GroupId | Receives every message independently | I | P3 | ConInt.DifferentConsumerGroup_ReceivesEveryMessageIndependently | The second group read all 5 messages; the first group's offsets are unaffected | PASS |
| CON-21 | Ordering within a partition | Same key processed in publish order | I | P3 | ConInt.MessagesWithSameKey_AreStoredInPublishOrder | seq-00 … seq-19 in insert order, one partition, ascending offsets | PASS |
| CON-22 | Graceful shutdown | In-flight message finished and committed; Close(); group left | U, I | P2 | Worker.StopAsync_RunningWorker_ClosesConsumerAndLeavesGroup; ConInt.GracefulShutdown_CommitsEverythingAndLeavesTheGroup | Group state Empty with 0 members right after stop; lag 0; "left consumer group" logged | PASS |
| CON-23 | Database outage longer than max.poll.interval.ms | No loss; consumer stays in the group | I | P2 | ConInt.DatabaseOutageLongerThanMaxPollInterval_ConsumerStaysInGroupAndLosesNothing | 12 s outage with max.poll.interval.ms = 8 s: group Stable with 1 member, exactly one assignment, no partitions lost; all stored | PASS |
| CON-24 | Subscribed topic does not exist yet | Warning; keeps running; consumes once the topic exists | U, I, E2E | P3 | Worker.Worker_TopicDoesNotExistYet_KeepsPollingAndProcessesMessagesOnceAvailable; ConInt.TopicCreatedAfterConsumerStarted_IsPickedUpWithoutRestart; E2E start-up | Warning logged once per 30 s; message stored after the topic was created | PASS |
| CON-25 | Unknown extra fields / missing optional fields | Deserialized with defaults | U | P2 | Proc.ProcessAsync_UnknownExtraFields_AreIgnored; Proc.ProcessAsync_MissingOptionalFields_UsesDefaults | Stored; schemaVersion defaults to 1; no correlation ID → NULL | PASS |
| CON-26 | Missing or invalid configuration | Fails fast with a clear error | U | P2 | ConOpt (10 tests: missing/malformed connection string (value not echoed), bootstrap servers, group, topic, DLT equal to topic, session > poll interval, retry ≥ poll interval; complete service graph) | `OptionsValidationException` naming the key | PASS |
| CON-27 | Unexpected exception during processing | Caught, logged; policy applied; host keeps running | U | P1 | Pipe.HandleAsync_UnexpectedErrorBelowMaxAttempts_RetriesWithoutCommitting / …ReachesMaxAttempts_DeadLettersAndCommits; Worker.Worker_UnexpectedExceptionInLoop_RecreatesConsumerAndKeepsHostRunning; Worker.Worker_FatalConsumerError_RecreatesConsumer | Retried 2 times, dead-lettered on the 3rd attempt; loop failures recreate the consumer; host not stopped | PASS |
| CON-28 | Logging | messageId, topic, partition, offset per message; errors with exception | U, E2E | P2 | Pipe.HandleAsync_StoredMessage_LogsWithKafkaPositionAndCorrelationScope; [evidence logs](evidence/logs/) | Scope has KafkaTopic, KafkaPartition, KafkaOffset, CorrelationId, MessageId | PASS |
| CON-29 | Offset commit failure | Logged; redelivery possible but no duplicate row | U | P3 | Pipe.HandleAsync_OffsetCommitFails_CompletesAndKeepsOffsetPending; Commit (6 tests); Worker.OnPartitionsRevoked_PendingOffsets_AreCommittedForRevokedPartitions | Commit failure logged and counted; offset retried on revoke/shutdown; redelivery would be a duplicate | PASS |

## C. Database

| ID | Scenario | Expected result | Level | Prio | Automated tests / evidence | Actual result | Status |
|---|---|---|---|---|---|---|---|
| DB-01 | Messages inserted into dbo.Messages | One row per processed message | I | P1 | Db.Repository_NewMessage_InsertsOneRowWithAllColumns; ConInt.ValidMessages_… | One row | PASS |
| DB-02 | Required columns contain the expected values | All columns match | I | P1 | Db.Repository_NewMessage_InsertsOneRowWithAllColumns (all 10 columns, datetime2(7) precision); ConInt.ValidMessages_… | All equal, including 100 ns timestamps | PASS |
| DB-03 | Duplicates prevented by a unique identifier | Second insert rejected and handled as a duplicate | I, E2E | P1 | Db.Repository_SameMessageIdTwice_StoresOneRowAndReportsDuplicate; Db.UniqueConstraint_DuplicateMessageIdInsertedDirectly_IsRejectedWithError2627; E2E | `SaveResult.Duplicate`; raw insert fails with error 2627 (UQ_Messages_MessageId) | PASS |
| DB-04 | Constraints and validations | Invalid data rejected | I | P1 | Db.Constraints_InvalidColumnValue_IsRejected (14 cases) | NULLs → 515; blank content/sender/topic, negative partition/offset → 547; content > 4000, sender/correlation > 100 → 2628 | PASS |
| DB-05 | Failed database operations do not commit offsets | Committed offset stays at the failed message | I, E2E | P1 | ConInt.DatabaseOffline_OffsetsAreNotCommittedAndEveryMessageIsStoredAfterRecovery; Pipe transient tests; E2E | Committed offsets identical before and during the outage | PASS |
| DB-06 | SQL script re-runnable | Second run succeeds without duplicate objects | I, M | P2 | Db.CreateMessagesTableScript_RunTwiceOnNewDatabase_SucceedsAndCreatesEveryObjectOnce; Db.CreateDatabasesScript_RunAgain_SucceedsWithoutChanges; `docker compose run --rm db-init` | Each of the 10 constraints and indexes exists once | PASS |
| DB-07 | Unicode content | Stored and read back unchanged | I | P2 | Db.Repository_UnicodeContent_IsStoredUnchanged (Hindi, Chinese, Arabic, emoji with ZWJ) | Unchanged | PASS |
| DB-08 | Maximum length | Stored completely | I | P2 | Db.Repository_ContentAtColumnLimit_IsStoredWithoutTruncation; E2E.DataIntegrity_MaximumLengthContent_IsStoredWithoutTruncation | 4000 UTF-16 units (with emoji) stored in full | PASS |
| DB-09 | Defaults and UTC | ConsumedAtUtc defaults to current UTC | I | P3 | Db.ConsumedAtUtc_NotSupplied_DefaultsToCurrentUtcTime; Proc (UTC conversion) | Default within ±2 min of UTC now | PASS |
| DB-10 | Concurrent inserts of the same MessageId | Exactly one row | I | P2 | Db.Repository_ConcurrentInsertsOfSameMessageId_StoreExactlyOneRow | 10 parallel inserts: 1 Inserted, 9 Duplicate, 1 row | PASS |
| DB-11 | Transaction atomicity | Failed insert leaves no partial data | I | P2 | Db.SaveChanges_OneOfTwoRowsViolatesConstraint_StoresNeitherRow | 0 rows after the failed SaveChanges | PASS |
| DB-12 | SQL-injection-like content | Stored as literal text | I | P2 | Db.Repository_SqlInjectionLikeContent_IsStoredAsLiteralText (3); E2E.DataIntegrity_… | Stored literally; table intact | PASS |
| DB-13 | Test database isolation | Separate test database; reset between tests; order independent | I | P2 | Db.TestDatabase_EachTest_StartsEmptyInSeparateDatabase; `IntegrationTestBase` truncates before every test; unique topics and groups | Connection database = MessagesDb_Test; 0 rows at the start of every test | PASS |
| DB-extra | Least-privilege login | Application login can insert and read, not delete | I | — | Db.AppLogin_LeastPrivilege_CanInsertAndReadButCannotDelete (all integration tests use this login) | DELETE → error 229 (permission denied) | PASS |

## D. Integration

| ID | Scenario | Expected result | Level | Prio | Automated tests / evidence | Actual result | Status |
|---|---|---|---|---|---|---|---|
| INT-01 | API → Kafka → Consumer → SQL Server | Row with the returned messageId within 10 s | E2E | P1 | E2E.PublishThroughApi_MessageIsStoredWithinTenSecondsAndTraceableByCorrelationId; E2E scenario PUB-01 | Stored after ≈1.1 s (test), ≈1 s (E2E script) | PASS |
| INT-02 | Multiple messages through the API | All stored; counts match; no duplicates | E2E | P1 | E2E.MultipleMessagesThroughApi_AreAllStoredWithoutDuplicates (25); E2E scenario (20) | Exact set stored | PASS |
| INT-03 | Stop consumer, publish, restart | Pending messages processed; lag back to 0 | E2E | P1 | E2E.ConsumerStoppedWhileApiPublishes_PendingMessagesAreProcessedAfterRestart; E2E scenario CON-09 | Lag 3 while stopped → 0 after restart; 3 stored | PASS |
| INT-04 | Simulated database failure | No commits during the outage; nothing lost | E2E | P1 | E2E.DatabaseFailureDuringFlow_NoMessageIsLost; E2E scenario (`docker stop` SQL Server) | Lag = 5 (test) / 3 (script) during the outage; all stored afterwards | PASS |
| INT-05 | Restart both applications | No unintended duplicates | E2E | P1 | E2E.RestartBothApplications_NoUnintendedDuplicateRecords | 10 distinct rows; restarted consumer: Stored 5, Duplicates 0 | PASS |
| INT-06 | Temporary Kafka and database connectivity issues | Both recover without restart; no loss, no duplicates | E2E | P1 | E2E.TemporaryKafkaAndDatabaseOutages_BothApplicationsRecoverWithoutLossOrDuplicates; E2E scenarios (SQL Server and Kafka stopped) | Every accepted message stored exactly once; no restarts | PASS |
| INT-07 | Correlation and traceability | Correlation ID in the Kafka header, consumer logs and the row | E2E | P2 | E2E.PublishThroughApi_… (header → Kafka → consumer log scope → DB); PubKafka.PostMessages_RealKafka_…; E2E scenario | `e2e-corr-001` / `e2e-demo-001` found in all places | PASS |
| INT-08 | End-to-end data integrity | Stored content identical to the request | E2E | P2 | E2E.DataIntegrity_SpecialContent_IsStoredExactlyAsSent (4); E2E.DataIntegrity_MaximumLengthContent_… | Identical | PASS |
| INT-09 | Poison message written directly to the topic | Dead-lettered; later valid messages stored | E2E | P2 | ConInt.PoisonMessages_…; E2E scenario CON-04 (console producer) | As expected | PASS |
| INT-10 | Reset group offsets to earliest | Everything reprocessed; row count unchanged | E2E | P2 | ConInt.OffsetsResetToEarliest_EverythingIsReprocessedWithoutNewRows; E2E scenario INT-10 | 10 duplicates, 0 new rows (test); all 565 records reprocessed: 563 duplicates skipped, 2 poison messages dead-lettered again, 0 stored, 562 rows before and after (script) | PASS |
| INT-11 | Two consumers under load | Each message stored exactly once | E2E | P2 | ConInt.TwoInstancesInSameGroup_…; E2E scenario CON-19 | As expected | PASS |
| INT-12 | Kafka down while the API receives requests | 503; then success after recovery; no phantom rows | E2E | P2 | E2E.KafkaDownWhileApiReceivesRequests_ClientRetryWithIdempotencyKeyStoresExactlyOneRow; PubKafka.Startup_WhileKafkaIsDown_…; E2E scenario | 503 while down; retry with the same Idempotency-Key → 202; exactly one row | PASS |
| INT-13 | Consumer killed during a burst | Every message stored exactly once after restart | E2E | P2 | E2E.ConsumerHardStoppedDuringBurst_EveryMessageIsStoredExactlyOnceAfterRestart (stopped after 46 of 300); E2E scenario (`Stop-Process -Force` during 500 messages) | Exact set of 300 / 500 MessageIds, no duplicates | PASS |

## E. Non-functional and configuration

| ID | Scenario | Expected result | Level | Prio | Automated tests / evidence | Actual result | Status |
|---|---|---|---|---|---|---|---|
| NFT-01 | No secrets in source control or logs | No passwords or full connection strings | U, I, M | P1 | Secrets.ApplicationFiles_ContainNoHardCodedPasswords; Secrets.LocalSecretsFromDotEnv_NeverAppearInRepositoryFilesOrLogs; LogSecretsTests.ConsumerLogs_SuccessAndLoginFailure_NeverContainThePassword; `.env` and user secrets are git-ignored | No hard-coded password in application files; the real `.env` passwords appear in no repository file or log; the password is not logged even when the login fails | PASS |
| NFT-02 | Load: 1000 messages | All stored; throughput recorded | E2E | P3 | E2E.Throughput_OneThousandMessages_AreAllStoredAndMeasured | Produced in 20 ms; consumed and stored in 6.5 s (≈154 msg/s per instance, including start-up and group join) | PASS |
| NFT-03 | Backlog recovery | Lag returns to 0 in acceptable time | E2E | P3 | E2E.Throughput_… (1000-message backlog); E2E.ConsumerHardStoppedDuringBurst_…; E2E scenario INT-13 (500-message backlog) | Backlogs drained in seconds; lag 0 | PASS |
| NFT-04 | Stability under continuous traffic | No crashes, unhandled exceptions or steady memory growth | M | P3 | `scripts/Invoke-SoakTest.ps1`, [evidence/Soak-Test.md](evidence/Soak-Test.md) | 10 minutes (instead of 30) at 20 messages/s: 12,000 accepted and 12,000 stored, 0 rejected, 0 duplicates, 0 error log entries, lag 0, both processes running; memory 100 → 92 MB (publisher) and 106 → 106 MB (consumer) | PASS |

---

## Coverage

Generated with coverlet and ReportGenerator from the final full run (all three test projects); start-up code
(`Program`) and source-generated files are excluded. The full per-class summary is in
[coverage/SummaryGithub.md](coverage/SummaryGithub.md), and the commands are in the README (section 11).

| Assembly | Line coverage |
|---|---|
| `Messaging.Publisher.Api` | 92.5% |
| `Messaging.Consumer.Worker` | 90.3% |
| `Messaging.Contracts` | 100% |
| **Total** | **91.3%** (1471 of 1611 lines; branch coverage 78.6%, method coverage 97.4%) |

The validation and processing logic is fully covered (100% line coverage): `PublishMessageRequestValidator`,
`MessagePublishingService`, `HybridCacheIdempotencyStore`, `MessageValidator`, `MessageProcessor`,
`MessageHandlingPipeline` (offset, retry and dead-letter rules), `FailureClassifier`, `ExponentialBackoffCalculator`
and `MessageRepository`. The lowest values are in start-up and infrastructure wiring that the end-to-end scripts
exercise but the in-process tests do not: the consumer's `LoggingSetup` (0%; the integration tests host the worker
with a test logger instead of the Serilog setup from `Program`, which the E2E and soak runs use), the consumer's
`KafkaClientFactory` (60.5%, the librdkafka log and error callbacks) and the publisher's
`TopicInitializationService` (73.8%; the first failed attempt is tested, repeated failures and a shutdown during
the retry delay are not).
