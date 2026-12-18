package com.example.serviceplatform.Repository;

import java.util.List;
import java.util.UUID;

import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;

import com.example.serviceplatform.Entity.ServiceEventOutbox;

public interface ServiceEventOutboxRepository extends JpaRepository<ServiceEventOutbox, UUID> {
    @Query("""
            select event from ServiceEventOutbox event
            where event.publishedAt is null
            order by event.createdAt asc
            """)
    List<ServiceEventOutbox> findPendingEvents(Pageable pageable);
}
