package com.example.serviceplatform.Kafka;

import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.example.serviceplatform.Entity.ServiceEventOutbox;
import com.example.serviceplatform.Service.ServiceEventOutboxService;

import tools.jackson.databind.ObjectMapper;

@Component
public class ServiceEventOutboxDispatcher {
    private static final Logger log = LoggerFactory.getLogger(ServiceEventOutboxDispatcher.class);

    private final ServiceEventOutboxService outboxService;
    private final ServiceEventPublisher publisher;
    private final ObjectMapper objectMapper;
    private final boolean kafkaEnabled;
    private final int batchSize;
    private final Set<UUID> eventsInFlight = ConcurrentHashMap.newKeySet();

    public ServiceEventOutboxDispatcher(
            ServiceEventOutboxService outboxService,
            ServiceEventPublisher publisher,
            ObjectMapper objectMapper,
            @Value("${app.kafka.enabled:false}") boolean kafkaEnabled,
            @Value("${app.kafka.outbox-batch-size:20}") int batchSize) {
        this.outboxService = outboxService;
        this.publisher = publisher;
        this.objectMapper = objectMapper;
        this.kafkaEnabled = kafkaEnabled;
        this.batchSize = batchSize;
    }

    @Scheduled(fixedDelayString = "${app.kafka.outbox-poll-interval-ms:1000}")
    public void dispatchPendingEvents() {
        if (!kafkaEnabled) {
            return;
        }

        List<ServiceEventOutbox> events = outboxService.findPendingEvents(batchSize);
        for (ServiceEventOutbox outboxEvent : events) {
            UUID inFlightEventId = outboxEvent.getId();
            if (!eventsInFlight.add(inFlightEventId)) {
                continue;
            }

            try {
                ServiceEvent event = objectMapper.readValue(outboxEvent.getPayload(), ServiceEvent.class);
                publisher.publish(event).whenComplete((sendResult, failure) -> {
                    try {
                        if (failure != null) {
                            return;
                        }

                        try {
                            outboxService.markPublished(inFlightEventId);
                            log.info("Outbox event {} marked published after Kafka acknowledgement",
                                    inFlightEventId);
                        } catch (Exception databaseFailure) {
                            log.error("Kafka acknowledged outbox event {}, but marking it published failed",
                                    inFlightEventId, databaseFailure);
                        }
                    } finally {
                        eventsInFlight.remove(inFlightEventId);
                    }
                });
            } catch (Exception exception) {
                log.error("Could not convert outbox event {} to ServiceEvent",
                        inFlightEventId, exception);
                eventsInFlight.remove(inFlightEventId);
            }
        }
    }
}
