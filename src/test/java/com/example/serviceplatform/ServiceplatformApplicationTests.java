package com.example.serviceplatform;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.example.serviceplatform.DTO.CreateService.CreateServiceRequest;
import com.example.serviceplatform.DTO.CreateService.CreateServiceResponse;
import com.example.serviceplatform.Entity.CreateServiceEntity;
import com.example.serviceplatform.Repository.CreateServiceRepository;
import com.example.serviceplatform.Service.CreateServiceService;
import com.example.serviceplatform.Entity.ServiceEventOutbox;
import com.example.serviceplatform.Repository.ServiceEventOutboxRepository;
import com.example.serviceplatform.Kafka.ServiceEvent;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

class ServiceplatformApplicationTests {

	@Test
	void createsServiceAndReturnsSavedServiceDetails() {
		CreateServiceRepository repository = org.mockito.Mockito.mock(CreateServiceRepository.class);
		ServiceEventOutboxRepository outboxRepository =
				org.mockito.Mockito.mock(ServiceEventOutboxRepository.class);
		CreateServiceService service =
				new CreateServiceService(repository, outboxRepository, new ObjectMapper());
		CreateServiceRequest request = new CreateServiceRequest(
				"Consultation", "09:00", "17:00", "30", 2, 1, 1);
		UUID savedId = UUID.randomUUID();
		CreateServiceEntity savedEntity = new CreateServiceEntity(
				savedId, request.getName(), request.getStartTime(), request.getEndTime(),
				request.getInterval(), request.getLimitOfEachSlot(), request.getSlotOpen(),
				request.getServiceVisible());
		when(repository.save(any(CreateServiceEntity.class))).thenReturn(savedEntity);

		CreateServiceResponse response = service.createService(request);

		ArgumentCaptor<CreateServiceEntity> entityCaptor = ArgumentCaptor.forClass(CreateServiceEntity.class);
		verify(repository).save(entityCaptor.capture());
		CreateServiceEntity savedRequest = entityCaptor.getValue();
		assertEquals(request.getName(), savedRequest.getName());
		assertEquals(request.getStartTime(), savedRequest.getStartTime());
		assertEquals(request.getEndTime(), savedRequest.getEndTime());
		assertEquals(request.getInterval(), savedRequest.getInterval());
		assertEquals(request.getLimitOfEachSlot(), savedRequest.getLimitOfEachSlot());
		assertEquals(request.getSlotOpen(), savedRequest.getSlotOpen());
		assertEquals(request.getServiceVisible(), savedRequest.getServiceVisible());
		assertEquals(savedId, response.getId());
		assertEquals(request.getName(), response.getName());
	}

	@Test
	void createsServiceAndInsertsOutboxEventInSameServiceOperation() {
		CreateServiceRepository repository = org.mockito.Mockito.mock(CreateServiceRepository.class);
		ServiceEventOutboxRepository outboxRepository =
				org.mockito.Mockito.mock(ServiceEventOutboxRepository.class);
		CreateServiceService service =
				new CreateServiceService(repository, outboxRepository, new ObjectMapper());
		CreateServiceRequest request = new CreateServiceRequest(
				"Consultation", "09:00", "17:00", "30", 2, 1, 1);
		UUID savedId = UUID.randomUUID();
		CreateServiceEntity savedEntity = new CreateServiceEntity(
				savedId, request.getName(), request.getStartTime(), request.getEndTime(),
				request.getInterval(), request.getLimitOfEachSlot(), request.getSlotOpen(),
				request.getServiceVisible());
		when(repository.save(any(CreateServiceEntity.class))).thenReturn(savedEntity);

		CreateServiceResponse response = service.createService(request);

		ArgumentCaptor<ServiceEventOutbox> outboxCaptor =
				ArgumentCaptor.forClass(ServiceEventOutbox.class);
		verify(outboxRepository).save(outboxCaptor.capture());
		ServiceEventOutbox outboxEvent = outboxCaptor.getValue();
		assertEquals(savedId, outboxEvent.getAggregateId());
		assertEquals("SERVICE_CREATED", outboxEvent.getEventType());
		try {
			ServiceEvent payload =
					new ObjectMapper().readValue(outboxEvent.getPayload(), ServiceEvent.class);
			assertEquals(request.getName(), payload.name());
			assertEquals(request.getStartTime(), payload.startTime());
			assertEquals(request.getEndTime(), payload.endTime());
			assertEquals(request.getInterval(), payload.interval());
			assertEquals(request.getLimitOfEachSlot(), payload.limitOfEachSlot());
			assertEquals(request.getSlotOpen(), payload.slotOpen());
			assertEquals(request.getServiceVisible(), payload.serviceVisible());
		} catch (JacksonException exception) {
			throw new AssertionError("Outbox payload is not valid JSON", exception);
		}
		assertEquals(savedId, response.getId());
	}
}
