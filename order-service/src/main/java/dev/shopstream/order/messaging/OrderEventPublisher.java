package dev.shopstream.order.messaging;

import dev.shopstream.order.domain.OrderCreated;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class OrderEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(OrderEventPublisher.class);

    private final KafkaTemplate<String, OrderCreated> kafkaTemplate;

    public OrderEventPublisher(KafkaTemplate<String, OrderCreated> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void publish(OrderCreated event) {
        // Key = orderId: every event of the same order goes to the same partition, so they stay in order.
        String key = event.orderId().toString();

        // send() is asynchronous: it returns a CompletableFuture right away.
        // We log the result when the broker answers (success = offset assigned, or failure).
        kafkaTemplate.send(KafkaTopicConfig.ORDER_EVENTS, key, event)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Failed to publish OrderCreated for order {}", key, ex);
                    } else {
                        var metadata = result.getRecordMetadata();
                        log.info("Published OrderCreated for order {} to {}-{} at offset {}",
                                key, metadata.topic(), metadata.partition(), metadata.offset());
                    }
                });
    }
}
