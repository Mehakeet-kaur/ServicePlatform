package com.example.serviceplatform.Kafka;

import java.time.LocalDate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import com.example.serviceplatform.Entity.ServiceEntity;
import com.example.serviceplatform.Repository.SlotsClosedRepository;
import com.example.serviceplatform.Repository.SlotsOpenRepository;

@Component
@ConditionalOnProperty(name = "app.kafka.enabled", havingValue = "true")
public class VisibleEventConsumer {
    private static final Logger log = LoggerFactory.getLogger(VisibleEventConsumer.class);
    private final SlotsOpenRepository slotsOpenRepository;
    private final SlotsClosedRepository slotsClosedRepository;

    public VisibleEventConsumer(SlotsOpenRepository slotsOpenRepository, SlotsClosedRepository slotsClosedRepository) {
        this.slotsOpenRepository = slotsOpenRepository;
        this.slotsClosedRepository = slotsClosedRepository;
    }

    @KafkaListener(
            topics = "${app.kafka.task-topic:visible-events}",
            groupId = "${spring.kafka.consumer.group-id:service-platform-consumer}")
    public void consume(VisibleEvent event) {
        log.info(
                "Received service event {} of type {} for service {}",
                event.eventId(),
                event.eventType(),
                event.serviceId());

        processService(event);
    }
    private void processService(VisibleEvent event) {
        // Implement the logic to process the visible event
        LocalDate now = LocalDate.now();
        LocalDate eventStartDate = event.startDate();
        LocalDate SlotOpenDate =  event.slotOpen() != null ? eventStartDate.minusDays(event.slotOpen()) : null;
        ServiceEntity serviceEntity = new ServiceEntity(null,
                event.eventType(),
                event.serviceId(),
                event.name(),
                event.startDate(),
                event.endDate(),
                event.interval(),
                event.limitOfEachSlot(),
                SlotOpenDate,
                event.occurredAt() // Set the occurredAt timestamp
        );
        if(now.isEqual(SlotOpenDate) || now.isAfter(SlotOpenDate)){
            // Save to slots open repository
            slotsOpenRepository.save(serviceEntity);
            log.info(
                    "Saved service event {} to the slots open repository",
                    event.eventId());
        } else {
            // Save to slots closed repository
            slotsClosedRepository.save(serviceEntity);
            log.info(
                    "Saved service event {} to the slots closed repository",
                    event.eventId());
        }
        log.info(
                "Processing visible service event {} of type {} for service {}",
                event.eventId(),
                event.eventType(),
                event.serviceId());
    }
}
