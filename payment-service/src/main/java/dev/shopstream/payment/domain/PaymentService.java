package dev.shopstream.payment.domain;

import dev.shopstream.payment.event.OrderCreated;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class PaymentService {

    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);

    private final PaymentRepository paymentRepository;

    public PaymentService(PaymentRepository paymentRepository) {
        this.paymentRepository = paymentRepository;
    }

    /**
     * Idempotent consumer: Kafka delivers at least once, so the same OrderCreated can arrive twice
     * (crash before the offset commit, rebalance, replay). The orderId is the idempotency key:
     * an order that already has a payment is skipped.
     *
     * @return true if the customer was charged now, false if this order was already charged before
     */
    @Transactional
    public boolean charge(OrderCreated order) {
        if (paymentRepository.existsByOrderId(order.orderId())) {
            log.info("Order {} is already charged, skipping duplicate event", order.orderId());
            return false;
        }

        // A real service would call the payment gateway here and pass orderId as its idempotency key,
        // so the gateway also refuses to charge the same order twice.
        paymentRepository.save(Payment.charged(order.orderId(), order.customerId(), order.totalAmount()));
        log.info("Charged customer {} {} for order {}", order.customerId(), order.totalAmount(), order.orderId());
        return true;
    }
}
