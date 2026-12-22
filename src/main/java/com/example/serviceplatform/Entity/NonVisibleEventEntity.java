package com.example.serviceplatform.Entity;

import java.time.Instant;
import java.time.LocalDate;
import java.util.UUID;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.Table;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Entity
@Table(
        name = "non_visible_events",
        indexes = @Index(name = "idx_non_visible_pending_date", columnList = "published, visible_date"))
@Data
@NoArgsConstructor
@AllArgsConstructor
public class NonVisibleEventEntity {
        @Id
        @GeneratedValue(strategy = GenerationType.UUID)
        public UUID id;
        @Column(name = "event_id", nullable = false)
        public UUID eventId;
        String eventType;
        UUID serviceId;
        String name;
        LocalDate startDate;
        LocalDate endDate;
        String interval;
        Integer limitOfEachSlot;
        Integer slotOpen;
        @Column(name = "visible_date", nullable = false)
        LocalDate visibleDate;
        @Column(nullable = false)
        public boolean published = false;
        Instant occurredAt;
}
