package com.example.serviceplatform.Service;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.example.serviceplatform.Entity.ServiceEventOutbox;
import com.example.serviceplatform.Repository.ServiceEventOutboxRepository;

@Service
public class ServiceEventOutboxService {
    private final ServiceEventOutboxRepository outboxRepository;

    public ServiceEventOutboxService(ServiceEventOutboxRepository outboxRepository) {
        this.outboxRepository = outboxRepository;
    }

    @Transactional(readOnly = true)
    public List<ServiceEventOutbox> findPendingEvents(int batchSize) {
        return outboxRepository.findPendingEvents(PageRequest.of(0, batchSize));
    }

    @Transactional
    public void markPublished(UUID eventId) {
        outboxRepository.findById(eventId).ifPresent(event -> {
            event.setPublishedAt(Instant.now());
            outboxRepository.save(event);
        });
    }
}
