package com.example.serviceplatform;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.data.domain.Pageable;

import com.example.serviceplatform.Entity.ServiceEventOutbox;
import com.example.serviceplatform.Kafka.KafkaTopicConfig;
import com.example.serviceplatform.Kafka.ServiceEvent;
import com.example.serviceplatform.Kafka.ServiceEventConsumer;
import com.example.serviceplatform.Kafka.ServiceEventOutboxDispatcher;
import com.example.serviceplatform.Kafka.ServiceEventPublisher;
import com.example.serviceplatform.Kafka.VisibleEvent;
import com.example.serviceplatform.Kafka.VisibleEventPublisher;
import com.example.serviceplatform.Repository.NonVisibleEventsRepository;
import com.example.serviceplatform.Service.ServiceEventOutboxService;
import com.example.serviceplatform.Service.ServiceEventVisibilityService;
import com.example.serviceplatform.Entity.NonVisibleEventEntity;
import tools.jackson.databind.ObjectMapper;

class KafkaImplementationTests {

    private ServiceEvent event(UUID eventId, UUID serviceId) {
        return new ServiceEvent(eventId, "SERVICE_CREATED", serviceId,
                "Consultation", "09:00", "17:00", "30", 2, 1, 1, Instant.now());
    }

    @SuppressWarnings("unchecked")
    @Test
    void publisherUsesAggregateKeyAndConfiguredTopic() {
        KafkaTemplate<String, ServiceEvent> kafkaTemplate = mock(KafkaTemplate.class);
        SendResult<String, ServiceEvent> sendResult = mock(SendResult.class);
        ServiceEventPublisher publisher =
                new ServiceEventPublisher(kafkaTemplate, "service-created");
        UUID serviceId = UUID.randomUUID();
        ServiceEvent event = event(UUID.randomUUID(), serviceId);
        when(kafkaTemplate.send(eq("service-created"), eq(serviceId.toString()), eq(event)))
                .thenReturn(CompletableFuture.completedFuture(sendResult));

        CompletableFuture<SendResult<String, ServiceEvent>> result = publisher.publish(event);

        assertTrue(result.isDone());
        verify(kafkaTemplate).send("service-created", serviceId.toString(), event);
        assertEquals("service-created", publisher.getTopicName());
    }

    @SuppressWarnings("unchecked")
    @Test
    void consumerForwardsIncomingEventToVisibleTopic() {
        KafkaTemplate<String, VisibleEvent> kafkaTemplate = mock(KafkaTemplate.class);
        SendResult<String, VisibleEvent> sendResult = mock(SendResult.class);
        UUID serviceId = UUID.randomUUID();
        ServiceEvent event = new ServiceEvent(
                UUID.randomUUID(), "SERVICE_CREATED", serviceId, "Consultation",
                LocalDate.now().plusDays(1).toString(), "17:00", "30", 2, 1, 1, Instant.now());
        VisibleEvent visibleEvent = new VisibleEvent(
                event.eventId(), event.eventType(), serviceId, event.name(), event.startTime(),
                event.endTime(), event.interval(), event.limitOfEachSlot(), event.slotOpen(),
                event.occurredAt());
        when(kafkaTemplate.send(eq("visible-events"), eq(serviceId.toString()), eq(visibleEvent)))
                .thenReturn(CompletableFuture.completedFuture(sendResult));
        VisibleEventPublisher publisher = new VisibleEventPublisher(kafkaTemplate, "visible-events");
        NonVisibleEventsRepository nonVisibleEventsRepository =
                mock(NonVisibleEventsRepository.class);
        ServiceEventConsumer consumer =
                new ServiceEventConsumer(publisher, nonVisibleEventsRepository);

        consumer.consume(event);

        verify(kafkaTemplate).send("visible-events", serviceId.toString(), visibleEvent);
    }

    @Test
    void consumerStoresEventWhenVisibilityDateIsBeforeStartDate() {
        VisibleEventPublisher publisher = mock(VisibleEventPublisher.class);
        NonVisibleEventsRepository nonVisibleEventsRepository =
                mock(NonVisibleEventsRepository.class);
        UUID serviceId = UUID.randomUUID();
        ServiceEvent event = new ServiceEvent(
                UUID.randomUUID(), "SERVICE_CREATED", serviceId, "Consultation",
                LocalDate.now().plusDays(10).toString(), "17:00", "30", 2, 1, 1, Instant.now());
        ServiceEventConsumer consumer =
                new ServiceEventConsumer(publisher, nonVisibleEventsRepository);

        consumer.consume(event);

        NonVisibleEventEntity expectedEntity = new NonVisibleEventEntity(
                null,
                event.eventId(),
                event.eventType(),
                event.serviceId(),
                event.name(),
                event.startTime(),
                event.endTime(),
                event.interval(),
                event.limitOfEachSlot(),
                event.slotOpen(),
                LocalDate.parse(event.startTime()).minusDays(event.serviceVisible()),
                false,
                event.occurredAt());
        verify(nonVisibleEventsRepository).save(expectedEntity);
        verify(publisher, never()).publish(any(VisibleEvent.class));
    }

    @SuppressWarnings("unchecked")
    @Test
    void visibilityServiceMarksRecordPublishedOnlyAfterKafkaAcknowledgement() {
        NonVisibleEventsRepository repository = mock(NonVisibleEventsRepository.class);
        VisibleEventPublisher publisher = mock(VisibleEventPublisher.class);
        UUID id = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        UUID serviceId = UUID.randomUUID();
        NonVisibleEventEntity entity = new NonVisibleEventEntity(
                id, eventId, "SERVICE_CREATED", serviceId, "Consultation",
                "09:00", "17:00", "30", 2, 1, LocalDate.now(), false, Instant.now());
        when(repository.findByPublishedFalseAndVisibleDateLessThanEqual(
                any(LocalDate.class), any(Pageable.class)))
                .thenReturn(List.of(entity));
        CompletableFuture<SendResult<String, VisibleEvent>> pendingSend = new CompletableFuture<>();
        when(publisher.publish(any(VisibleEvent.class)))
                .thenReturn(pendingSend);

        ServiceEventVisibilityService service =
                new ServiceEventVisibilityService(repository, publisher, true, 50);
        service.checkAndPublishNonVisibleEvents();

        assertFalse(entity.published);
        verify(repository, never()).save(entity);

        pendingSend.complete(mock(SendResult.class));

        assertTrue(entity.published);
        verify(repository).save(entity);
    }

    @SuppressWarnings("unchecked")
    @Test
    void visibilityServiceSchedulesRetryWhenKafkaSendFails() {
        NonVisibleEventsRepository repository = mock(NonVisibleEventsRepository.class);
        VisibleEventPublisher publisher = mock(VisibleEventPublisher.class);
        NonVisibleEventEntity entity = new NonVisibleEventEntity(
                UUID.randomUUID(), UUID.randomUUID(), "SERVICE_CREATED", UUID.randomUUID(),
                "Consultation", "09:00", "17:00", "30", 2, 1,
                LocalDate.now(), false, Instant.now());
        when(repository.findByPublishedFalseAndVisibleDateLessThanEqual(
                any(LocalDate.class), any(Pageable.class)))
                .thenReturn(List.of(entity));
        CompletableFuture<SendResult<String, VisibleEvent>> failed = new CompletableFuture<>();
        failed.completeExceptionally(new RuntimeException("broker unavailable"));
        when(publisher.publish(any(VisibleEvent.class))).thenReturn(failed);

        ServiceEventVisibilityService service =
                new ServiceEventVisibilityService(repository, publisher, true, 50);
        service.checkAndPublishNonVisibleEvents();

        assertFalse(entity.published);
        verify(repository, never()).save(entity);
    }

    @SuppressWarnings("unchecked")
    @Test
    void visibilityServiceLeavesRecordUnpublishedWhenKafkaSendFails() {
        NonVisibleEventsRepository repository = mock(NonVisibleEventsRepository.class);
        VisibleEventPublisher publisher = mock(VisibleEventPublisher.class);
        NonVisibleEventEntity entity = new NonVisibleEventEntity(
                UUID.randomUUID(), UUID.randomUUID(), "SERVICE_CREATED", UUID.randomUUID(),
                "Consultation", "09:00", "17:00", "30", 2, 1,
                LocalDate.now(), false, Instant.now());
        when(repository.findByPublishedFalseAndVisibleDateLessThanEqual(
                any(LocalDate.class), any(Pageable.class)))
                .thenReturn(List.of(entity));
        CompletableFuture<SendResult<String, VisibleEvent>> failed = new CompletableFuture<>();
        failed.completeExceptionally(new RuntimeException("broker unavailable"));
        when(publisher.publish(any(VisibleEvent.class))).thenReturn(failed);

        ServiceEventVisibilityService service =
                new ServiceEventVisibilityService(repository, publisher, true, 50);
        service.checkAndPublishNonVisibleEvents();

        assertFalse(entity.isPublished());
        verify(repository, never()).save(entity);
    }

    @Test
    void dispatcherMarksOutboxPublishedAfterSendAcknowledgement() throws Exception {
        ServiceEventOutboxService outboxService = mock(ServiceEventOutboxService.class);
        ServiceEventPublisher publisher = mock(ServiceEventPublisher.class);
        ObjectMapper objectMapper = mock(ObjectMapper.class);
        UUID outboxId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        UUID serviceId = UUID.randomUUID();
        ServiceEvent event = event(eventId, serviceId);
        ServiceEventOutbox outbox = new ServiceEventOutbox(
                outboxId, serviceId, "SERVICE_CREATED", "{}");
        outbox.setId(outboxId);
        when(outboxService.findPendingEvents(20)).thenReturn(List.of(outbox));
        when(objectMapper.readValue("{}", ServiceEvent.class)).thenReturn(event);
        SendResult<String, ServiceEvent> sendResult = mock(SendResult.class);
        when(publisher.publish(event))
                .thenReturn(CompletableFuture.completedFuture(sendResult));

        ServiceEventOutboxDispatcher dispatcher =
                new ServiceEventOutboxDispatcher(
                        outboxService, publisher, objectMapper, true, 20);
        dispatcher.dispatchPendingEvents();

        verify(outboxService).markPublished(outboxId);
    }

    @Test
    void dispatcherLeavesOutboxUnpublishedAfterSendFailure() throws Exception {
        ServiceEventOutboxService outboxService = mock(ServiceEventOutboxService.class);
        ServiceEventPublisher publisher = mock(ServiceEventPublisher.class);
        ObjectMapper objectMapper = mock(ObjectMapper.class);
        UUID outboxId = UUID.randomUUID();
        UUID serviceId = UUID.randomUUID();
        ServiceEvent event = event(UUID.randomUUID(), serviceId);
        ServiceEventOutbox outbox = new ServiceEventOutbox(
                outboxId, serviceId, "SERVICE_CREATED", "{}");
        outbox.setId(outboxId);
        when(outboxService.findPendingEvents(20)).thenReturn(List.of(outbox));
        when(objectMapper.readValue("{}", ServiceEvent.class)).thenReturn(event);
        CompletableFuture<SendResult<String, ServiceEvent>> failed = new CompletableFuture<>();
        failed.completeExceptionally(new RuntimeException("broker unavailable"));
        when(publisher.publish(event)).thenReturn(failed);

        ServiceEventOutboxDispatcher dispatcher =
                new ServiceEventOutboxDispatcher(
                        outboxService, publisher, objectMapper, true, 20);
        dispatcher.dispatchPendingEvents();

        verify(outboxService, never()).markPublished(outboxId);
    }

    @Test
    void dispatcherDoesNothingWhenKafkaDisabled() {
        ServiceEventOutboxService outboxService = mock(ServiceEventOutboxService.class);
        ServiceEventPublisher publisher = mock(ServiceEventPublisher.class);
        ObjectMapper objectMapper = mock(ObjectMapper.class);

        ServiceEventOutboxDispatcher dispatcher =
                new ServiceEventOutboxDispatcher(
                        outboxService, publisher, objectMapper, false, 20);
        dispatcher.dispatchPendingEvents();

        verify(outboxService, never()).findPendingEvents(any(Integer.class));
    }

    @Test
    void topicConfigReadsPartitionsAndReplicas() {
        KafkaTopicConfig config = new KafkaTopicConfig();
        NewTopic serviceCreatedTopic =
                config.serviceCreatedTopic("service-created", 2, (short) 1);
        NewTopic visibleEventTopic =
                config.visibleEventTopic("visible-events", 2, (short) 1);

        assertEquals("service-created", serviceCreatedTopic.name());
        assertEquals(2, serviceCreatedTopic.numPartitions());
        assertEquals(1, serviceCreatedTopic.replicationFactor());
        assertEquals("visible-events", visibleEventTopic.name());
        assertEquals(2, visibleEventTopic.numPartitions());
        assertEquals(1, visibleEventTopic.replicationFactor());
    }
}
