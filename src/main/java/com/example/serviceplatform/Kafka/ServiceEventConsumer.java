package com.example.serviceplatform.Kafka;

import java.time.LocalDate;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import com.example.serviceplatform.Entity.NonVisibleEventEntity;
import com.example.serviceplatform.Repository.NonVisibleEventsRepository;

@Component
@ConditionalOnProperty(name = "app.kafka.enabled", havingValue = "true")
public class ServiceEventConsumer {
    private static final Logger log = LoggerFactory.getLogger(ServiceEventConsumer.class);
    private final VisibleEventPublisher visibleEventPublisher;
    private final NonVisibleEventsRepository nonVisibleEventsRepository;

    public ServiceEventConsumer(
            VisibleEventPublisher visibleEventPublisher,
            NonVisibleEventsRepository nonVisibleEventsRepository) {
        this.visibleEventPublisher = visibleEventPublisher;
        this.nonVisibleEventsRepository = nonVisibleEventsRepository;
    }

    @KafkaListener(
            topics = "${app.kafka.task-topic:service-created}",
            groupId = "${spring.kafka.consumer.group-id:service-platform-consumer}")
    public void consume(ServiceEvent event) {
        log.info(
                "Received service event {} of type {} for service {}",
                event.eventId(),
                event.eventType(),
                event.serviceId());

        processEvent(event);
    }

    private void processEvent(ServiceEvent event) {
        LocalDate today = LocalDate.now();
        LocalDate startDate = LocalDate.parse(event.startTime());
        LocalDate visibleDate = startDate.minusDays(event.serviceVisible());
        if (!visibleDate.isAfter(today)) {
            // Publish to visible-events
            VisibleEvent visibleEvent = new VisibleEvent(
                    event.eventId(),
                    event.eventType(),
                    event.serviceId(),
                    event.name(),
                    event.startTime(),
                    event.endTime(),
                    event.interval(),
                    event.limitOfEachSlot(),
                    event.slotOpen(),
                    event.occurredAt());
            visibleEventPublisher.publish(visibleEvent).join();
            log.info(
                    "Published service event {} to the visible topic",
                    event.eventId());
        } else {
            // Save as non-visible
            NonVisibleEventEntity nonVisibleEvent = new NonVisibleEventEntity(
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
                    visibleDate,
                    false,
                    event.occurredAt());
            nonVisibleEventsRepository.save(nonVisibleEvent);
            log.info(
                    "Saving service event {} as non-visible",
                    event.eventId());
        }
    }

}
