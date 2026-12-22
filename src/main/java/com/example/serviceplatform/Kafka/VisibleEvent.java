package com.example.serviceplatform.Kafka;

import java.time.Instant;
import java.time.LocalDate;
import java.util.UUID;

public record VisibleEvent(
        UUID eventId,
        String eventType,
        UUID serviceId,
        String name,
        LocalDate startDate,
        LocalDate endDate,
        String interval,
        Integer limitOfEachSlot,
        Integer slotOpen,
        Instant occurredAt) {
}