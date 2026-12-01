package dev.shopstream.order.api;

import dev.shopstream.order.domain.Order;
import dev.shopstream.order.domain.OrderStatus;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record OrderResponse(
        UUID id,
        String customerId,
        String productId,
        int quantity,
        BigDecimal totalAmount,
        OrderStatus status,
        Instant createdAt) {

    static OrderResponse from(Order order) {
        return new OrderResponse(order.getId(), order.getCustomerId(), order.getProductId(),
                order.getQuantity(), order.getTotalAmount(), order.getStatus(), order.getCreatedAt());
    }
}
