package dev.shopstream.order.messaging;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Topic auto-creation is off in our cluster, so the service declares its own topic.
 * On startup Spring's KafkaAdmin creates it if it doesn't exist yet (and does nothing if it does).
 */
@Configuration
public class KafkaTopicConfig {

    public static final String ORDER_EVENTS = "order-events";

    @Bean
    NewTopic orderEventsTopic(
            @Value("${shopstream.kafka.partitions:3}") int partitions,
            @Value("${shopstream.kafka.replicas:3}") short replicas) {
        return TopicBuilder.name(ORDER_EVENTS)
                .partitions(partitions)   // up to 3 consumers in one group can work in parallel
                .replicas(replicas)       // 3 copies on 3 brokers (1 in tests: single broker)
                .build();
    }
}
