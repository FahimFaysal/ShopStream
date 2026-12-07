package dev.shopstream.payment.domain;

import dev.shopstream.payment.event.OrderCreated;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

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
     * @throws InvalidOrderEventException if the event can never be charged (for example the amount is missing)
     */
    @Transactional
    public boolean charge(OrderCreated order) {
        // Check the event first. A broken event must fail loudly here, with a clear message,
        // instead of failing later on a database constraint that looks like something else.
        validate(order);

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

    /**
     * Used by the listener after a database error, to find out whether a payment for this order really exists.
     */
    @Transactional(readOnly = true)
    public boolean isCharged(UUID orderId) {
        return paymentRepository.existsByOrderId(orderId);
    }

    private static void validate(OrderCreated order) {
        List<String> problems = new ArrayList<>();
        if (order.orderId() == null) {
            problems.add("orderId is missing");
        }
        if (order.customerId() == null || order.customerId().isBlank()) {
            problems.add("customerId is missing");
        }
        if (order.totalAmount() == null) {
            problems.add("totalAmount is missing");
        } else if (order.totalAmount().signum() <= 0) {
            problems.add("totalAmount must be greater than 0");
        }
        if (!problems.isEmpty()) {
            throw new InvalidOrderEventException(order.orderId(), problems);
        }
    }
}
