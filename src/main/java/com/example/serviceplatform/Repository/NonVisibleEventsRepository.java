package com.example.serviceplatform.Repository;

import java.util.UUID;
import java.time.LocalDate;
import java.util.Collection;
import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import com.example.serviceplatform.Entity.NonVisibleEventEntity;

import jakarta.transaction.Transactional;

import org.springframework.data.domain.Pageable;

public interface NonVisibleEventsRepository extends JpaRepository<NonVisibleEventEntity, UUID> {
   List<NonVisibleEventEntity> findByPublishedFalseAndVisibleDateLessThanEqualOrderByVisibleDateAscIdAsc(
        LocalDate today, Pageable pageable);

    @Modifying
    @Transactional
    @Query("update NonVisibleEventEntity e set e.published = true where e.id in :ids")
    int markPublished(@Param("ids") Collection<UUID> ids);
}
