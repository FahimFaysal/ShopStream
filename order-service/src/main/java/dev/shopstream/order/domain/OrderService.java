package dev.shopstream.order.domain;

import dev.shopstream.order.messaging.OrderEventPublisher;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.util.Optional;
import java.util.UUID;

@Service
public class OrderService {

    private final OrderRepository orderRepository;
    private final OrderEventPublisher orderEventPublisher;

    public OrderService(OrderRepository orderRepository, OrderEventPublisher orderEventPublisher) {
        this.orderRepository = orderRepository;
        this.orderEventPublisher = orderEventPublisher;
    }

    @Transactional
    public Order placeOrder(String customerId, String productId, int quantity, BigDecimal totalAmount) {
        Order order = orderRepository.save(Order.create(customerId, productId, quantity, totalAmount));

        orderEventPublisher.publish(OrderCreated.from(order));

        // Known gap, fixed in milestone 6 (transactional outbox):
        // the DB commit and the Kafka send are two separate systems ("dual write").
        // If Kafka is down after the commit, the order exists but the event is never sent.
        return order;
    }

    @Transactional(readOnly = true)
    public Optional<Order> findOrder(UUID id) {
        return orderRepository.findById(id);
    }
}
