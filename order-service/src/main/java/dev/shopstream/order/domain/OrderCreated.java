package dev.shopstream.order.domain;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Event published to the "order-events" topic when a new order is saved.
 * It is a fact ("an order was created"), so it is immutable: a Java record.
 */
public record OrderCreated(
        UUID orderId,
        String customerId,
        String productId,
        int quantity,
        BigDecimal totalAmount,
        Instant createdAt) {

    public static OrderCreated from(Order order) {
        return new OrderCreated(
                order.getId(),
                order.getCustomerId(),
                order.getProductId(),
                order.getQuantity(),
                order.getTotalAmount(),
                order.getCreatedAt());
    }
}
