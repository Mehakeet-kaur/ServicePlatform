package com.example.serviceplatform.Kafka;

import java.time.Instant;
import java.util.UUID;

public record ServiceEvent(
        UUID eventId,
        String eventType,
        UUID serviceId,
        String name,
        String startTime,
        String endTime,
        String interval,
        Integer limitOfEachSlot,
        Integer slotOpen,
        Integer serviceVisible,
        Instant occurredAt) {
}
