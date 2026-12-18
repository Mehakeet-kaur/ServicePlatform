package com.example.serviceplatform.Service;


import java.time.Instant;
import java.util.UUID;

import com.example.serviceplatform.DTO.CreateService.CreateServiceRequest;
import com.example.serviceplatform.DTO.CreateService.CreateServiceResponse;
import com.example.serviceplatform.Entity.CreateServiceEntity;
import com.example.serviceplatform.Entity.ServiceEventOutbox;
import com.example.serviceplatform.Repository.ServiceEventOutboxRepository;
import com.example.serviceplatform.Repository.CreateServiceRepository;
import com.example.serviceplatform.Kafka.ServiceEvent;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

@Service
public class CreateServiceService {
    private final CreateServiceRepository createServiceRepository;
    private final ServiceEventOutboxRepository outboxRepository;
    private final ObjectMapper objectMapper;

    
    public CreateServiceService(CreateServiceRepository createServiceRepository,
                                ServiceEventOutboxRepository outboxRepository,
                                ObjectMapper objectMapper) {
        this.createServiceRepository = createServiceRepository;
        this.outboxRepository = outboxRepository;
        this.objectMapper = objectMapper;
    }

    @Transactional
    public CreateServiceResponse createService(CreateServiceRequest request) {
        CreateServiceEntity entity = new CreateServiceEntity(null, request.getName(), request.getStartTime(), request.getEndTime(), request.getInterval(), request.getLimitOfEachSlot(), request.getSlotOpen(), request.getServiceVisible());

        CreateServiceEntity savedEntity = createServiceRepository.save(entity);

        CreateServiceResponse response = new CreateServiceResponse(savedEntity.getId(), savedEntity.getName());
        if (outboxRepository != null) {
            try {
                ServiceEvent event = new ServiceEvent(
                        UUID.randomUUID(),
                        "SERVICE_CREATED",
                        savedEntity.getId(),
                        savedEntity.getName(),
                        savedEntity.getStartTime(),
                        savedEntity.getEndTime(),
                        savedEntity.getInterval(),
                        savedEntity.getLimitOfEachSlot(),
                        savedEntity.getSlotOpen(),
                        savedEntity.getServiceVisible(),
                        Instant.now());
                String payload = objectMapper.writeValueAsString(event);
                outboxRepository.save(new ServiceEventOutbox(
                        null,
                        savedEntity.getId(),
                        "SERVICE_CREATED",
                        payload));
            } catch (JacksonException exception) {
                throw new IllegalStateException("Could not create service-created outbox event", exception);
            }
        }

        return response;
    }
}
