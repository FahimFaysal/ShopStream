package dev.shopstream.order.domain;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.util.Optional;
import java.util.UUID;

@Service
public class OrderService {

    private final OrderRepository orderRepository;

    public OrderService(OrderRepository orderRepository) {
        this.orderRepository = orderRepository;
    }

    @Transactional
    public Order placeOrder(String customerId, String productId, int quantity, BigDecimal totalAmount) {
        Order order = orderRepository.save(Order.create(customerId, productId, quantity, totalAmount));

        // TODO (milestone 1, you write this): publish an OrderCreated event to the "order-events" topic.
        //  - Use the order id as the message key. Why? Think about ordering per order.
        //  - Inject your own OrderEventPublisher (or KafkaTemplate) through the constructor.
        //  - Question for later (milestone 6): what happens if the DB commit succeeds but Kafka is down?

        return order;
    }

    @Transactional(readOnly = true)
    public Optional<Order> findOrder(UUID id) {
        return orderRepository.findById(id);
    }
}
