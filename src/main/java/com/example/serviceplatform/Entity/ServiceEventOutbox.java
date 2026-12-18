package com.example.serviceplatform.Entity;

import java.time.Instant;
import java.util.UUID;

import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Entity
@Table(name = "service_event_outbox")
@Data
@NoArgsConstructor
@AllArgsConstructor
public class ServiceEventOutbox {
    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    public UUID id;

    public UUID aggregateId;
    public String eventType;
    public String payload;
    public Instant createdAt = Instant.now();
    public Instant publishedAt;

    public ServiceEventOutbox(UUID id, UUID aggregateId, String eventType, String payload) {
        this.id = id;
        this.aggregateId = aggregateId;
        this.eventType = eventType;
        this.payload = payload;
        this.createdAt = Instant.now();
    }
}
