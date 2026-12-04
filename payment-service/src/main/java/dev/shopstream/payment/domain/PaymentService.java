package dev.shopstream.payment.domain;

import dev.shopstream.payment.event.OrderCreated;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

@Service
public class PaymentService {

    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);

    /**
     * Milestone 2: only pretends to charge the customer.
     * Milestone 3 makes this idempotent (the same order is never charged twice),
     * and milestone 5 publishes PaymentSucceeded / PaymentFailed.
     */
    public void charge(OrderCreated order) {
        log.info("Charging customer {} {} for order {}", order.customerId(), order.totalAmount(), order.orderId());
    }
}
