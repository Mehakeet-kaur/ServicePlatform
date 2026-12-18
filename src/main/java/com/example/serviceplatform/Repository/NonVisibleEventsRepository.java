package com.example.serviceplatform.Repository;

import java.util.UUID;
import java.time.LocalDate;
import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;
import com.example.serviceplatform.Entity.NonVisibleEventEntity;
import org.springframework.data.domain.Pageable;

public interface NonVisibleEventsRepository extends JpaRepository<NonVisibleEventEntity, UUID> {
    List<NonVisibleEventEntity> findByPublishedFalseAndVisibleDateLessThanEqual(
            LocalDate today, Pageable pageable);
}
