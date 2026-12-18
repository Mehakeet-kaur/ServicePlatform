package com.example.serviceplatform.Kafka;

import java.util.concurrent.CompletableFuture;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

@Component
public class ServiceEventPublisher {
    private static final Logger log = LoggerFactory.getLogger(ServiceEventPublisher.class);

    private final KafkaTemplate<String, ServiceEvent> kafkaTemplate;
    private final String topicName;

    public ServiceEventPublisher(
            KafkaTemplate<String, ServiceEvent> kafkaTemplate,
            @Value("${app.kafka.task-topic:service-created}") String topicName) {
        this.kafkaTemplate = kafkaTemplate;
        this.topicName = topicName;
    }

    public CompletableFuture<SendResult<String, ServiceEvent>> publish(ServiceEvent event) {
        CompletableFuture<SendResult<String, ServiceEvent>> result =
                kafkaTemplate.send(topicName, event.serviceId().toString(), event);
        result.whenComplete((sendResult, failure) -> {
            if (failure == null) {
                log.info("Kafka acknowledged service event {} of type {}",
                        event.eventId(), event.eventType());
            } else {
                log.error("Kafka send failed for service event {} of type {}",
                        event.eventId(), event.eventType(), failure);
            }
        });
        return result;
    }

    public String getTopicName() {
        return topicName;
    }
}
