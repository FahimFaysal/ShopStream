package dev.shopstream.notification.event;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * This service's own copy of the OrderCreated event.
 * Services share the JSON contract, not Java classes, so each one can be built and deployed on its own.
 * (Milestone 4 replaces this with an Avro schema in Schema Registry.)
 */
public record OrderCreated(
        UUID orderId,
        String customerId,
        String productId,
        int quantity,
        BigDecimal totalAmount,
        Instant createdAt) {
}
