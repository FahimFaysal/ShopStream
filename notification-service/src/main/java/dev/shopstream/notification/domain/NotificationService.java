package dev.shopstream.notification.domain;

import dev.shopstream.notification.event.OrderCreated;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

@Service
public class NotificationService {

    private static final Logger log = LoggerFactory.getLogger(NotificationService.class);

    /** Milestone 2: logs the email instead of sending it. */
    public void sendOrderReceived(OrderCreated order) {
        log.info("Email to customer {}: we received your order {} ({} x {})",
                order.customerId(), order.orderId(), order.quantity(), order.productId());
    }
}
