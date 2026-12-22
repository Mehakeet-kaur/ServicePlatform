package com.example.serviceplatform.Entity;

import java.time.Instant;
import java.time.LocalDate;
import java.util.UUID;

import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Entity
public class ServiceEntity {
    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    public UUID id;
    String eventType;
    UUID serviceId;
    String name;
    LocalDate startDate;
    LocalDate endDate;
    String interval;
    Integer limitOfEachSlot;
    LocalDate slotOpen;
    Instant occurredAt;
}
