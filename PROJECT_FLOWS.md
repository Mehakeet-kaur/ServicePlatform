# Project Feature Flows

This guide describes the flows implemented in the project today. The only HTTP
endpoint currently implemented is service creation; Kafka handles publishing that
event and making services visible when their visibility date arrives.

## 1. Create a service over HTTP

**Endpoint:** `POST /createService`

1. [PlatformController](src/main/java/com/example/serviceplatform/Controller/PlatformController.java)
   receives a `CreateServiceRequest` and calls `CreateServiceService`.
2. [CreateServiceService](src/main/java/com/example/serviceplatform/Service/CreateServiceService.java)
   creates and saves a [CreateServiceEntity](src/main/java/com/example/serviceplatform/Entity/CreateServiceEntity.java)
   in the `services` table.
3. The service builds a `SERVICE_CREATED` [ServiceEvent](src/main/java/com/example/serviceplatform/Kafka/ServiceEvent.java)
   using the saved service ID and current time.
4. It serializes that event as JSON and saves a [ServiceEventOutbox](src/main/java/com/example/serviceplatform/Entity/ServiceEventOutbox.java)
   row in the same transaction as the service. This keeps the service row and its
   event record together if the transaction commits or rolls back.
5. The endpoint returns a `CreateServiceResponse` containing the saved service ID
   and name. It does not wait for Kafka to publish the event.

## 2. Publish service-created events from the outbox

1. [ServiceEventOutboxDispatcher](src/main/java/com/example/serviceplatform/Kafka/ServiceEventOutboxDispatcher.java)
   polls the outbox at the configured interval, unless Kafka is disabled.
2. [ServiceEventOutboxRepository](src/main/java/com/example/serviceplatform/Repository/ServiceEventOutboxRepository.java)
   selects rows whose `publishedAt` is null, oldest first. The dispatcher requests
   a bounded batch.
3. The dispatcher deserializes each JSON payload into a `ServiceEvent`.
4. [ServiceEventPublisher](src/main/java/com/example/serviceplatform/Kafka/ServiceEventPublisher.java)
   sends it to the configured service-created topic, using the service ID as the
   Kafka key.
5. After Kafka acknowledges the send, [ServiceEventOutboxService](src/main/java/com/example/serviceplatform/Service/ServiceEventOutboxService.java)
   sets `publishedAt`. On a send or conversion failure, the outbox row is not marked
   published and remains eligible for a later poll.

The dispatcher keeps an in-memory in-flight set to avoid dispatching the same row
twice concurrently in one application instance.

## 3. Consume service-created events

When Kafka is enabled, [ServiceEventConsumer](src/main/java/com/example/serviceplatform/Kafka/ServiceEventConsumer.java)
listens to the configured service-created topic and calculates the event's visibility
date:

`visibility date = start date - serviceVisible days`

- **Already visible:** If the visibility date is today or earlier, the consumer
  maps the `ServiceEvent` to a [VisibleEvent](src/main/java/com/example/serviceplatform/Kafka/VisibleEvent.java)
  and sends it to the visible-events topic. It waits for the send future to complete
  before returning from the listener.
- **Visible in the future:** The consumer saves a [NonVisibleEventEntity](src/main/java/com/example/serviceplatform/Entity/NonVisibleEventEntity.java)
  in the `non_visible_events` table with `published=false` and the calculated
  visibility date.

## 4. Publish events when their visibility date arrives

1. [ServiceEventVisibilityScheduler](src/main/java/com/example/serviceplatform/Schedular/ServiceEventVisibilityScheduler.java)
   invokes [ServiceEventVisibilityService](src/main/java/com/example/serviceplatform/Service/ServiceEventVisibilityService.java)
   once an hour.
2. If Kafka is disabled, the service returns without querying or publishing.
3. Otherwise, [NonVisibleEventsRepository](src/main/java/com/example/serviceplatform/Repository/NonVisibleEventsRepository.java)
   returns up to the configured batch size of records with `published=false` and a
   visibility date on or before today. The current query does not specify a sort
   order.
4. The service maps each row to a `VisibleEvent` and sends it through
   [VisibleEventPublisher](src/main/java/com/example/serviceplatform/Kafka/VisibleEventPublisher.java),
   using the service ID as the Kafka key.
5. Only after Kafka acknowledges the send does the service set `published=true` and
   save the database row. A failed send is logged and leaves the row unpublished for
   a later scheduler run.

The in-flight set prevents duplicate sends from overlapping runs in the same
application instance. It does not coordinate multiple application instances.

## 5. Kafka configuration and topics

[KafkaTopicConfig](src/main/java/com/example/serviceplatform/Kafka/KafkaTopicConfig.java)
creates the service-created and visible-events topics only when
`app.kafka.enabled=true`. Topic names, partition count, and replica count are
configurable. The producer uses string keys and JSON values. The configured
consumer deserializes service-created values as `ServiceEvent`.

Kafka is disabled by default (`app.kafka.enabled=false`). With it disabled:

- The HTTP create flow still saves the service and outbox row.
- The outbox dispatcher does not publish.
- The service-event listener is not registered.
- The visibility scheduler returns without publishing.

## Configuration currently used

| Property | Default in `application.properties` | Purpose |
|---|---:|---|
| `app.kafka.enabled` | `false` | Enables Kafka processing |
| `app.kafka.task-topic` | `service-created` | Service-created event topic |
| `app.kafka.visible-topic` | `visible-events` | Visible event topic |
| `app.kafka.outbox-poll-interval-ms` | `1000` | Outbox poll delay |
| `app.kafka.outbox-batch-size` | `50` | Maximum outbox rows per poll |
| `app.kafka.visibility-batch-size` | `50` | Maximum due visibility rows per hourly run |
| `app.kafka.topic-partitions` | `1` | Partitions for configured topics |
| `app.kafka.topic-replicas` | `1` | Replicas for configured topics |

These properties can be overridden using the corresponding environment-variable
placeholders in `src/main/resources/application.properties`.

## Delivery behavior and limitations

- Batches are bounded. The visibility scheduler handles at most 50 rows per run with
  the current configuration; remaining rows can be picked up on later runs after
  published rows stop matching the query.
- A failed publish remains unpublished and is eligible for a later attempt. There is
  no persisted retry count or retry limit.
- If Kafka accepts a message but the application fails before saving
  `published=true`, that row can be sent again. Kafka and the database do not share
  an atomic transaction, so this flow does not guarantee duplicate-free Kafka
  records.
- The in-flight guards are process-local. Multiple application instances may
  concurrently select the same unpublished row.
- There is no consumer of the visible-events topic in this project yet.
