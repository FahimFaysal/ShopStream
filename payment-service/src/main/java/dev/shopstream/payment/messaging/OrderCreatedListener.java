package dev.shopstream.payment.messaging;

import dev.shopstream.payment.domain.PaymentService;
import dev.shopstream.payment.event.OrderCreated;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

@Component
public class OrderCreatedListener {

    private static final Logger log = LoggerFactory.getLogger(OrderCreatedListener.class);

    private final PaymentService paymentService;

    public OrderCreatedListener(PaymentService paymentService) {
        this.paymentService = paymentService;
    }

    // Group id comes from spring.kafka.consumer.group-id (payment-service).
    // Every instance of payment-service joins the same group, so they share the partitions.
    // The offset is committed after this method returns normally: at-least-once delivery.
    @KafkaListener(topics = "order-events")
    public void onOrderCreated(OrderCreated event,
                               @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                               @Header(KafkaHeaders.OFFSET) long offset) {
        log.info("Received OrderCreated for order {} from partition {} at offset {}",
                event.orderId(), partition, offset);
        paymentService.charge(event);
    }
}
