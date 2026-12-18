package com.example.serviceplatform.Kafka;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
@ConditionalOnProperty(name = "app.kafka.enabled", havingValue = "true")
public class KafkaTopicConfig {

    @Bean
    public NewTopic serviceCreatedTopic(
            @Value("${app.kafka.task-topic:service-created}") String topicName,
            @Value("${app.kafka.topic-partitions:1}") int partitions,
            @Value("${app.kafka.topic-replicas:1}") short replicas) {
            return TopicBuilder.name(topicName)
                .partitions(partitions)
                .replicas(replicas)
                .build();
    }
    @Bean
    public NewTopic visibleEventTopic(
            @Value("${app.kafka.visible-topic:visible-events}") String topicName,
            @Value("${app.kafka.topic-partitions:1}") int partitions,
            @Value("${app.kafka.topic-replicas:1}") short replicas) {
            return TopicBuilder.name(topicName)
                .partitions(partitions)
                .replicas(replicas)
                .build();
    }
}
