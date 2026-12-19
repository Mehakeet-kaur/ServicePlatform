package com.example.serviceplatform.Service;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.PageRequest;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import com.example.serviceplatform.Entity.NonVisibleEventEntity;
import com.example.serviceplatform.Kafka.VisibleEvent;
import com.example.serviceplatform.Kafka.VisibleEventPublisher;
import com.example.serviceplatform.Repository.NonVisibleEventsRepository;

@Service
public class ServiceEventVisibilityService {
    private static final Logger log = LoggerFactory.getLogger(ServiceEventVisibilityService.class);

    private final NonVisibleEventsRepository nonVisibleEventsRepository;
    private final VisibleEventPublisher visibleEventPublisher;
    private final boolean kafkaEnabled;
    private final int batchSize;
    

    public ServiceEventVisibilityService(
            NonVisibleEventsRepository nonVisibleEventsRepository,
            VisibleEventPublisher visibleEventPublisher,
            @Value("${app.kafka.enabled:false}") boolean kafkaEnabled,
            @Value("${app.kafka.visibility-batch-size:50}") int batchSize) {
        if (batchSize < 1) {
            throw new IllegalArgumentException("Visibility batch size must be greater than zero");
        }
        this.nonVisibleEventsRepository = nonVisibleEventsRepository;
        this.visibleEventPublisher = visibleEventPublisher;
        this.kafkaEnabled = kafkaEnabled;
        this.batchSize = batchSize;
    }
    private VisibleEvent toVisibleEvent(NonVisibleEventEntity event) {
        return new VisibleEvent(
                event.getEventId(),
                event.getEventType(),
                event.getServiceId(),
                event.getName(),
                event.getStartTime(),
                event.getEndTime(),
                event.getInterval(),
                event.getLimitOfEachSlot(),
                event.getSlotOpen(),
                event.getOccurredAt());
    }
    public void checkAndPublishNonVisibleEvents() {
    if (!kafkaEnabled) return;

        while (true) {
            List<NonVisibleEventEntity> events = nonVisibleEventsRepository
                .findByPublishedFalseAndVisibleDateLessThanEqualOrderByVisibleDateAscIdAsc(
                    LocalDate.now(), PageRequest.of(0, batchSize));
            if (events.isEmpty()) return;

            Map<UUID, CompletableFuture<SendResult<String, VisibleEvent>>> sends = new LinkedHashMap<>();
            for (NonVisibleEventEntity e : events) {
                try {
                    sends.put(e.getId(), visibleEventPublisher.publish(toVisibleEvent(e)));
                } catch (RuntimeException ex) {
                    log.error("Could not start publishing {}", e.getEventId(), ex);
                }
            }

            List<UUID> acked = new ArrayList<>();
            sends.forEach((id, future) -> {
                try {
                    future.get(10, TimeUnit.SECONDS);
                    acked.add(id);
                } catch (Exception ex) {
                    log.error("Publish failed for {}", id, ex);
                }
            });

            if (!acked.isEmpty()) {
                nonVisibleEventsRepository.markPublished(acked);
            }

            // stop if anything failed (avoids spinning on the same bad rows) or the backlog is drained
            if (acked.size() < events.size() || events.size() < batchSize)    return;
        }
    }
}
//     public void checkAndPublishNonVisibleEvents() {
//         if (!kafkaEnabled) {
//             return;
//         }

//         List<NonVisibleEventEntity> events =
//                 nonVisibleEventsRepository.findByPublishedFalseAndVisibleDateLessThanEqual(
//                         LocalDate.now(), PageRequest.of(0, batchSize));

//         for (NonVisibleEventEntity event : events) {
//             if (!eventsInFlight.add(event.getId())) {
//                 continue;
//             }

//             VisibleEvent visibleEvent = new VisibleEvent(
//                     event.getEventId(),
//                     event.getEventType(),
//                     event.getServiceId(),
//                     event.getName(),
//                     event.getStartTime(),
//                     event.getEndTime(),
//                     event.getInterval(),
//                     event.getLimitOfEachSlot(),
//                     event.getSlotOpen(),
//                     event.getOccurredAt());

//             try {
//                 visibleEventPublisher.publish(visibleEvent).whenComplete((sendResult, failure) -> {
//                     try {
//                         if (failure != null) {
//                             log.error("Failed to publish visible event {}", event.getEventId(), failure);
//                             return;
//                         }

//                         event.setPublished(true);
//                         nonVisibleEventsRepository.save(event);
//                         log.info("Kafka acknowledged visible event {}; marked it published",
//                                 event.getEventId());
//                     } catch (RuntimeException updateFailure) {
//                         log.error("Could not update visible event {} after Kafka send completion",
//                                 event.getEventId(), updateFailure);
//                     } finally {
//                         eventsInFlight.remove(event.getId());
//                     }
//                 });
//             } catch (RuntimeException publishFailure) {
//                 eventsInFlight.remove(event.getId());
//                 log.error("Could not start publishing visible event {}",
//                         event.getEventId(), publishFailure);
//             }
//         }
//     }
// }
