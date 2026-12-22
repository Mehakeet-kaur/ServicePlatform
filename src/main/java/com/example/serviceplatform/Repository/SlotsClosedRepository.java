package com.example.serviceplatform.Repository;

import java.time.LocalDate;
import java.util.List;
import java.util.UUID;

import org.springframework.data.jpa.repository.JpaRepository;

import com.example.serviceplatform.Entity.ServiceEntity;

public interface SlotsClosedRepository extends JpaRepository<ServiceEntity, UUID> {
    List<ServiceEntity> findBySlotOpenLessThanEqualOrderBySlotOpenAscIdAsc(LocalDate today);
}
