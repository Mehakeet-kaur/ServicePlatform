# ServicePlatform: Detailed Workflow and Object Map

This document follows the Java source currently in `src/main/java` and separates
working paths from code that is present but incomplete. The application is a
Spring Boot service with one HTTP endpoint, a database-backed transactional
outbox, and optional Kafka event/visibility processing.

## 1. System overview

```mermaid
flowchart TD
    BOOT["ServiceplatformApplication.main(args)<br/>SpringApplication.run"]
    HTTP["POST /createService<br/>PlatformController.createService(request)"]
    DTO["CreateServiceRequest<br/>name, startTime, endTime, interval,<br/>limitOfEachSlot, slotOpen, serviceVisible"]
    CREATE["CreateServiceService.createService(request)<br/>@Transactional"]
    SERVICE_REPO["CreateServiceRepository.save(CreateServiceEntity)"]
    SERVICE_DB[("services table<br/>CreateServiceEntity")]
    RESPONSE["CreateServiceResponse<br/>saved id + name"]
    EVENT["ServiceEvent<br/>eventId, serviceId, service data, occurredAt"]
    JSON["ObjectMapper.writeValueAsString(event)"]
    OUTBOX_REPO["ServiceEventOutboxRepository.save(outbox)"]
    OUTBOX_DB[("service_event_outbox<br/>payload + publishedAt")]
    DISPATCH["ServiceEventOutboxDispatcher.dispatchPendingEvents()<br/>fixed-delay poll; Kafka-enabled only"]
    FIND_OUTBOX["ServiceEventOutboxService.findPendingEvents(batchSize)<br/>oldest unpublished first"]
    PUBLISH_SERVICE["ServiceEventPublisher.publish(event)<br/>service-created topic; serviceId key"]
    KAFKA_SERVICE[("Kafka: service-created topic")]
    MARK_OUTBOX["ServiceEventOutboxService.markPublished(id)<br/>set publishedAt after ack"]
    CONSUMER["ServiceEventConsumer.consume(event)<br/>processEvent(event)"]
    DECISION{"start date - serviceVisible days<br/>is today or earlier?"}
    DIRECT["VisibleEvent mapped from ServiceEvent"]
    SAVE_PENDING["NonVisibleEventEntity<br/>visibleDate + published=false"]
    PENDING_DB[("non_visible_events table")]
    SCHED["ServiceEventVisibilityScheduler.checkAndPublishNonVisibleEvents()<br/>hourly"]
    VIS_SERVICE["ServiceEventVisibilityService.checkAndPublishNonVisibleEvents()"]
    DUE["NonVisibleEventsRepository<br/>find due unpublished rows in pages"]
    VISIBLE_PUBLISH["VisibleEventPublisher.publish(VisibleEvent)<br/>visible-events topic; serviceId key"]
    KAFKA_VISIBLE[("Kafka: visible-events topic")]
    ACK["NonVisibleEventsRepository.markPublished(ids)<br/>after send acknowledgements"]
    VISIBLE_CONSUMER["VisibleEventConsumer.consume(event)<br/>processService(event)"]
    SLOT_DECISION{"today >= start date - slotOpen days?"}
    OPEN["SlotsOpenRepository.save(ServiceEntity)"]
    CLOSED["SlotsClosedRepository.save(ServiceEntity)"]
    SLOT_SCHED["OpenSlotsShifting.checkAndMoveSlots()<br/>hourly; currently empty"]

    BOOT --> HTTP
    HTTP --> DTO --> CREATE
    CREATE --> SERVICE_REPO --> SERVICE_DB
    SERVICE_DB --> CREATE
    CREATE --> RESPONSE
    CREATE --> EVENT --> JSON --> OUTBOX_REPO --> OUTBOX_DB
    OUTBOX_DB --> FIND_OUTBOX --> DISPATCH --> PUBLISH_SERVICE --> KAFKA_SERVICE
    KAFKA_SERVICE --> CONSUMER --> DECISION
    DECISION -- "yes" --> DIRECT --> VISIBLE_PUBLISH
    DECISION -- "no: future visibility" --> SAVE_PENDING --> PENDING_DB
    PENDING_DB --> SCHED --> VIS_SERVICE --> DUE --> VISIBLE_PUBLISH
    VISIBLE_PUBLISH --> KAFKA_VISIBLE
    KAFKA_VISIBLE --> VISIBLE_CONSUMER --> SLOT_DECISION
    SLOT_DECISION -- "yes" --> OPEN
    SLOT_DECISION -- "no" --> CLOSED
    KAFKA_SERVICE -. "send acknowledged" .-> MARK_OUTBOX
    MARK_OUTBOX --> OUTBOX_DB
    KAFKA_VISIBLE -. "send acknowledged" .-> ACK
    ACK --> PENDING_DB
    BOOT -. "scheduled component" .-> SLOT_SCHED
```

**Important:** this overview shows intended connections where source code clearly
expresses them. The final `VisibleEventConsumer` -> slots edge currently does not
compile: its repositories accept `ServiceEntity`, but the consumer passes a
`VisibleEvent`. See [Known gaps and runtime caveats](#9-known-gaps-and-runtime-caveats).

## 2. Startup and configuration

1. `ServiceplatformApplication.main(String[] args)` calls
   `SpringApplication.run(...)`. `@SpringBootApplication` enables component
   discovery and auto-configuration; `@EnableScheduling` activates scheduled
   methods.
2. Spring constructs controller, service, repository, Kafka, and scheduler
   beans through constructor injection.
3. `app.kafka.enabled` defaults to `false` in
   `src/main/resources/application.properties`.
   `KafkaTopicConfig`, `ServiceEventConsumer`, and `VisibleEventConsumer` are
   conditional on the property being `true`. The two scheduled dispatch paths
   also check the injected flag and return without querying/publishing while
   Kafka is disabled.
4. The producer uses string keys and JSON values. The configured consumer uses
   string keys and JSON values, with the default value type set to
   `ServiceEvent`. Topic names, scheduler delays, batch limits, and broker
   address come from the same properties file and its environment-variable
   placeholders.

## 3. HTTP service creation and outbox write

**Entry:** `POST /createService`

| Step | Function and object transition |
|---|---|
| 1 | Spring MVC binds the JSON body into `CreateServiceRequest`: `name`, `startTime`, `endTime`, `interval`, `limitOfEachSlot`, `slotOpen`, and `serviceVisible`. |
| 2 | `PlatformController.createService(CreateServiceRequest)` delegates directly to `CreateServiceService.createService(request)`. |
| 3 | The transactional service constructs `CreateServiceEntity` with a null ID and copies each request field. |
| 4 | `CreateServiceRepository.save(entity)` persists it to the `services` table. The generated UUID and saved entity are then used by all following steps. |
| 5 | The service creates a `CreateServiceResponse(savedEntity.id, savedEntity.name)` and a `ServiceEvent`. The event receives a random `eventId`, type `SERVICE_CREATED`, the saved service UUID, the saved service fields, and `Instant.now()` as `occurredAt`. |
| 6 | `ObjectMapper.writeValueAsString(event)` serializes the event. `ServiceEventOutboxRepository.save(new ServiceEventOutbox(...))` stores the service UUID as `aggregateId`, event type, and JSON payload in `service_event_outbox`. The entity sets `createdAt` on construction; `publishedAt` is initially null. |
| 7 | The method returns `CreateServiceResponse`. Because the method is `@Transactional`, the service and outbox writes participate in the same transaction and commit/roll back together. Kafka publishing is not awaited by this request. |

`CreateServiceService` contains a null check around `outboxRepository`, but
constructor injection requires the repository bean; under normal Spring wiring
the outbox write is part of this flow. JSON serialization failure is wrapped in
`IllegalStateException`, causing the transaction to fail rather than returnintg a
success-shaped response.

## 4. Outbox dispatch to the service-created topic

**Entry:** `ServiceEventOutboxDispatcher.dispatchPendingEvents()`, scheduled by
`fixedDelayString = app.kafka.outbox-poll-interval-ms` (default 1000 ms).

```mermaid
sequenceDiagram
    participant Timer as Spring scheduler
    participant D as ServiceEventOutboxDispatcher
    participant S as ServiceEventOutboxService
    participant R as ServiceEventOutboxRepository
    participant DB as service_event_outbox
    participant M as ObjectMapper
    participant P as ServiceEventPublisher
    participant K as Kafka service-created topic
    Timer->>D: dispatchPendingEvents()
    D->>D: if Kafka disabled, return
    D->>S: findPendingEvents(batchSize)
    S->>R: findPendingEvents(PageRequest.of(0, batchSize))
    R->>DB: publishedAt is null; order by createdAt ascending
    DB-->>D: List<ServiceEventOutbox>
    loop each outbox row not already in local in-flight set
        D->>M: readValue(payload, ServiceEvent.class)
        M-->>D: ServiceEvent
        D->>P: publish(event)
        P->>K: send(topic, serviceId.toString(), event)
        K-->>P: CompletableFuture acknowledgement/failure
        alt acknowledged
            P-->>D: future completes successfully
            D->>S: markPublished(outboxId)
            S->>R: findById(id), set publishedAt=now, save
            R->>DB: update outbox row
        else failure
            D->>D: leave publishedAt null; clear in-flight ID
        end
    end
```

Details:

- The dispatcher returns immediately when `app.kafka.enabled=false`; it does not
  query the outbox.
- `ServiceEventOutboxService.findPendingEvents(int)` supplies
  `PageRequest.of(0, batchSize)`. The repository query selects
  `publishedAt is null` ordered by `createdAt` ascending.
- `eventsInFlight` is a process-local concurrent set keyed by outbox row UUID.
  It prevents the same row being handled twice simultaneously by this dispatcher
  instance, but is not a distributed lock.
- `ServiceEventPublisher.publish(ServiceEvent)` sends to the configured task
  topic using the **service UUID** string as the Kafka key and returns a
  `CompletableFuture<SendResult<String, ServiceEvent>>`.
- On successful future completion the callback invokes
  `ServiceEventOutboxService.markPublished(UUID)`. That method looks up the
  outbox row, stamps `publishedAt = Instant.now()`, and saves it.
- If conversion fails, the dispatcher logs the error and removes the ID from the
  in-flight set. If Kafka send fails, the callback leaves the row unpublished
  and removes the ID, so a later poll can retry. If Kafka acknowledges but the
  database update fails, the log reports it; the outbox row can be sent again.

## 5. Service-created event consumption and visibility decision

**Entry:** `ServiceEventConsumer.consume(ServiceEvent)`, a Kafka listener on
`app.kafka.task-topic` with the configured consumer group. The listener bean
exists only when Kafka is enabled.

1. `consume` logs the event identifiers/type and calls private
   `processEvent(ServiceEvent)`.
2. `processEvent` parses `event.startTime()` using `LocalDate.parse`, then
   computes `visibleDate = startDate.minusDays(event.serviceVisible())`.
3. If `visibleDate` is today or earlier, the consumer maps the service event to
   a `VisibleEvent` (same event/service fields except `serviceVisible`) and
   calls `VisibleEventPublisher.publish(visibleEvent).join()`. The listener waits
   for that Kafka send to complete.
4. If `visibleDate` is in the future, the consumer constructs a
   `NonVisibleEventEntity` containing the event data, calculated `visibleDate`,
   `published=false`, and `occurredAt`, then calls
   `NonVisibleEventsRepository.save(entity)`.

The listener is the consumer of the service-created event; it does not publish
the event itself. It either forwards immediately to `visible-events` or stores a
future-dated row for the visibility scheduler.

## 6. Scheduled publication of due visible events

**Entry:** `ServiceEventVisibilityScheduler.checkAndPublishNonVisibleEvents()`,
scheduled with cron `0 0 * * * *` (once at the top of each hour). It delegates to
`ServiceEventVisibilityService.checkAndPublishNonVisibleEvents()`.

1. The service returns if Kafka is disabled.
2. It repeatedly queries
   `NonVisibleEventsRepository.findByPublishedFalseAndVisibleDateLessThanEqualOrderByVisibleDateAscIdAsc(today, PageRequest.of(0, batchSize))`.
   The rows are due (`visibleDate <= today`), unpublished, ordered by date then
   ID, and limited to one page.
3. Each `NonVisibleEventEntity` is mapped by `toVisibleEvent(...)` to a
   `VisibleEvent`; `serviceVisible` and `visibleDate` are intentionally not in
   that outbound event shape.
4. For each row the service starts a send using
   `VisibleEventPublisher.publish(VisibleEvent)`. It gathers send futures in a
   `LinkedHashMap<UUID, CompletableFuture<SendResult<String, VisibleEvent>>>`.
   A synchronous exception starting an individual send is logged.
5. The service waits up to 10 seconds for each future. It collects IDs whose
   send was acknowledged and calls
   `NonVisibleEventsRepository.markPublished(ackedIds)`. That repository method
   bulk-updates `published=true`; it does not save each entity separately.
6. If any row in the fetched batch failed to start/send, it stops rather than
   repeatedly selecting the same failing rows during this run. It also stops
   when the fetched page is smaller than the configured batch size. A full
   successful batch causes another query/page cycle.

The in-flight map/set pattern from older implementation notes is not present in
the current visibility service. The current protection is bounded paging and
stopping after a partially failed batch; it does not coordinate concurrent app
instances.

## 7. Visible event and slot processing (present but not buildable)

The source contains `VisibleEventConsumer.consume(VisibleEvent)` and
`processService(VisibleEvent)`. Its intended decision is:

1. Parse `event.startTime()` as a `LocalDate`.
2. Compute `SlotOpenDate = eventStartDate.minusDays(event.slotOpen())`.
3. If today is on/after that date, save to `SlotsOpenRepository`; otherwise save
   to `SlotsClosedRepository`.
4. Both repositories extend `JpaRepository<ServiceEntity, UUID>`.

This path currently cannot compile because `processService` passes a
`VisibleEvent` to `save`, whose repositories require a `ServiceEntity`. The
`ServiceEntity` entity has no conversion method shown in this flow. Also, the
listener topic placeholder reads `app.kafka.task-topic` (default literal
`visible-events`) rather than `app.kafka.visible-topic`; with the normal
application property it resolves to the service-created topic. The actual
visible-topic consumer wiring therefore needs correction before this can be
treated as an operating downstream stage.

`OpenSlotsShifting.checkAndMoveSlots()` is scheduled hourly but its body is
empty. It currently does not read or update any object/repository.

## 8. Objects, repositories, and persistence map

| Object | Role / fields that move through the flow | Persistence or consumer |
|---|---|---|
| `CreateServiceRequest` | HTTP input: name, start/end time, interval, per-slot limit, slot-open days, service-visible days | Bound by `PlatformController`; copied into `CreateServiceEntity` |
| `CreateServiceEntity` | Persisted service values and generated UUID | `CreateServiceRepository` -> `services` |
| `CreateServiceResponse` | Only generated service UUID and name | Returned by HTTP endpoint |
| `ServiceEvent` | Event UUID/type, service UUID/data, `serviceVisible`, occurrence instant | JSON in outbox; published on service-created; consumed by `ServiceEventConsumer` |
| `ServiceEventOutbox` | Outbox UUID, aggregate/service UUID, event type, JSON payload, creation/publication instants | `ServiceEventOutboxRepository` -> `service_event_outbox` |
| `VisibleEvent` | Event UUID/type, service UUID/data, occurrence instant; no `serviceVisible` | Published to visible-events; intended input to `VisibleEventConsumer` |
| `NonVisibleEventEntity` | Event fields plus `visibleDate` and `published` state | `NonVisibleEventsRepository` -> `non_visible_events` |
| `ServiceEntity` | Slot-stage entity fields: event type/service UUID/name/time/interval/limits/slot-open | Declared as the entity type of both slot repositories |

`CreateServiceRepository`, `ServiceEventOutboxRepository`, and
`NonVisibleEventsRepository` are Spring Data JPA repositories. The latter also
defines the due-row query and bulk `markPublished` update. `SlotsOpenRepository`
and `SlotsClosedRepository` are separate interfaces but share the same
`ServiceEntity` type; the entity does not declare separate table mappings in the
current source.

## 9. Known gaps and runtime caveats

- **Current build failure:** `.\gradlew.bat test` fails during `compileJava`
  because `VisibleEventConsumer` passes `VisibleEvent` to repositories that
  accept `ServiceEntity`. Tests do not run until this type mismatch is resolved.
- **Visible listener topic key:** `VisibleEventConsumer` uses the
  `app.kafka.task-topic` property instead of `app.kafka.visible-topic`. The
  default configured task topic is `service-created`, not `visible-events`.
- **Visible consumer deserialization:** the global consumer default value type
  is configured as `ServiceEvent`, while the intended visible listener method
  accepts `VisibleEvent`. The serializer/deserializer/type-header behavior
  should be checked when wiring that consumer.
- **Date-shaped string requirement:** both consumers call `LocalDate.parse` on
  `startTime`, so the value must be ISO date text (`yyyy-MM-dd`). The DTO and
  entity declare it as an unconstrained `String`; examples in tests include
  time-like values such as `"09:00"`, which are not parseable dates. The
  request model does not validate this format. In particular,
  `KafkaImplementationTests.consumerStoresEventWhenVisibilityDateIsBeforeStartDate`
  supplies `"09:00"` and invokes `ServiceEventConsumer`, so it will fail during
  date parsing once compilation reaches the test phase.
- **Null/range validation:** `serviceVisible` and `slotOpen` feed directly into
  date arithmetic; null values are not guarded in the service-created consumer.
  The slot consumer guards null `slotOpen` but then compares against a possibly
  null date. Request DTO fields have no validation annotations.
- **Slot persistence mapping:** both slot repositories use `ServiceEntity`, but
  the consumer creates `VisibleEvent`; additionally `ServiceEntity` uses
  Spring Data's `org.springframework.data.annotation.Id` instead of JPA's
  `jakarta.persistence.Id` and has no explicit table name. Its JPA mapping should
  be verified as part of completing that stage.
- **Delivery is at-least-once in failure windows:** Kafka acknowledgement and
  database `publishedAt`/`published` updates are not one atomic transaction. A
  process failure after Kafka accepted a record but before the database update
  can produce a duplicate on retry. The in-flight guard, where present, is
  local to one process.
- **No visible-topic sink after slots yet:** the only apparent consumer is the
  incomplete `VisibleEventConsumer`; there is no further implemented downstream
  processor.
- **Slot shifting placeholder:** `OpenSlotsShifting` runs hourly but has no
  implementation.

## 10. Configuration quick reference

Values below are the defaults in `src/main/resources/application.properties`;
environment variables shown are the placeholders used there.

| Property | Default | Environment override | Used by |
|---|---|---|---|
| `app.kafka.enabled` | `false` | No placeholder in current file | Topic bean/listeners, outbox dispatcher, visibility service |
| `spring.kafka.bootstrap-servers` | `localhost:9092` | `KAFKA_BOOTSTRAP_SERVERS` | Kafka clients |
| `app.kafka.task-topic` | `service-created` | `KAFKA_SERVICE_TOPIC` | Service event publisher/consumer |
| `app.kafka.visible-topic` | `visible-events` | `KAFKA_VISIBLE_TOPIC` | Visible event publisher and topic bean |
| `app.kafka.outbox-poll-interval-ms` | `1000` | `KAFKA_OUTBOX_POLL_INTERVAL_MS` | Outbox scheduled dispatcher |
| `app.kafka.outbox-batch-size` | `50` | `KAFKA_OUTBOX_BATCH_SIZE` | Outbox page size |
| `app.kafka.visibility-batch-size` | `50` | `KAFKA_VISIBILITY_BATCH_SIZE` | Due visibility page size |
| `app.kafka.topic-partitions` | `1` | `KAFKA_TOPIC_PARTITIONS` | Both `NewTopic` beans |
| `app.kafka.topic-replicas` | `1` | `KAFKA_TOPIC_REPLICAS` | Both `NewTopic` beans |
| `spring.kafka.consumer.group-id` | `service-platform-consumer` | `KAFKA_CONSUMER_GROUP` | Both listener annotations |

`KafkaTopicConfig.serviceCreatedTopic(...)` and
`KafkaTopicConfig.visibleEventTopic(...)` declare topics only when Kafka is
enabled. `ServiceEventPublisher` and `VisibleEventPublisher` send with
`serviceId.toString()` as the Kafka message key.

## 11. Source and test references

- Startup: `src/main/java/com/example/serviceplatform/ServiceplatformApplication.java`
- HTTP entry point: `src/main/java/com/example/serviceplatform/Controller/PlatformController.java`
- Creation/outbox transaction: `src/main/java/com/example/serviceplatform/Service/CreateServiceService.java`
- Outbox poller/publisher: `src/main/java/com/example/serviceplatform/Kafka/ServiceEventOutboxDispatcher.java`
- Service-created listener: `src/main/java/com/example/serviceplatform/Kafka/ServiceEventConsumer.java`
- Visibility scheduler/service: `src/main/java/com/example/serviceplatform/Schedular/ServiceEventVisibilityScheduler.java` and `src/main/java/com/example/serviceplatform/Service/ServiceEventVisibilityService.java`
- Visible listener/slot stage: `src/main/java/com/example/serviceplatform/Kafka/VisibleEventConsumer.java`
- Slot-shifting placeholder: `src/main/java/com/example/serviceplatform/Schedular/OpenSlotsShifting.java`
- Kafka behavior tests: `src/test/java/com/example/serviceplatform/KafkaImplementationTests.java`
- HTTP service/outbox tests: `src/test/java/com/example/serviceplatform/ServiceplatformApplicationTests.java`
