package com.example.serviceplatform.Kafka;

import java.util.concurrent.CompletableFuture;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

@Component
public class VisibleEventPublisher {
    private static final Logger log = LoggerFactory.getLogger(VisibleEventPublisher.class);

    private final KafkaTemplate<String, VisibleEvent> kafkaTemplate;
    private final String topicName;

    public VisibleEventPublisher(
            KafkaTemplate<String, VisibleEvent> kafkaTemplate,
            @Value("${app.kafka.visible-topic:visible-events}") String topicName) {
        this.kafkaTemplate = kafkaTemplate;
        this.topicName = topicName;
    }

    public CompletableFuture<SendResult<String, VisibleEvent>> publish(VisibleEvent event) {
        CompletableFuture<SendResult<String, VisibleEvent>> result =
                kafkaTemplate.send(topicName, event.serviceId().toString(), event);
        result.whenComplete((sendResult, failure) -> {
            if (failure == null) {
                log.info("Kafka acknowledged visible event {} on topic {}",
                        event.eventId(), topicName);
            } else {
                log.error("Kafka send failed for visible event {} on topic {}",
                        event.eventId(), topicName, failure);
            }
        });
        return result;
    }
}
