package dev.shopstream.notification.messaging;

import dev.shopstream.notification.domain.NotificationService;
import dev.shopstream.notification.event.OrderCreated;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

@Component
public class OrderCreatedListener {

    private static final Logger log = LoggerFactory.getLogger(OrderCreatedListener.class);

    private final NotificationService notificationService;

    public OrderCreatedListener(NotificationService notificationService) {
        this.notificationService = notificationService;
    }

    // A different group (notification-service) from payment-service,
    // so this service also receives every OrderCreated event.
    @KafkaListener(topics = "order-events")
    public void onOrderCreated(OrderCreated event,
                               @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                               @Header(KafkaHeaders.OFFSET) long offset) {
        log.info("Received OrderCreated for order {} from partition {} at offset {}",
                event.orderId(), partition, offset);
        notificationService.sendOrderReceived(event);
    }
}
