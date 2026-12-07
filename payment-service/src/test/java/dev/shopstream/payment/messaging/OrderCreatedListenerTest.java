package dev.shopstream.payment.messaging;

import dev.shopstream.payment.domain.PaymentService;
import dev.shopstream.payment.event.OrderCreated;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Plain unit test (no Spring, no Docker) for the listener's catch block.
 * A real race between two consumers is hard to create in a test, so PaymentService is a Mockito mock.
 */
class OrderCreatedListenerTest {

    private final PaymentService paymentService = mock(PaymentService.class);
    private final OrderCreatedListener listener = new OrderCreatedListener(paymentService);
    private final OrderCreated event =
            new OrderCreated(UUID.randomUUID(), "c-1", "p-42", 2, new BigDecimal("59.98"), Instant.now());

    @Test
    void skipsWhenAnotherConsumerChargedTheOrderAtTheSameTime() {
        // UNIQUE(order_id) failed, and a payment for this order exists: a real duplicate.
        when(paymentService.charge(event)).thenThrow(new DataIntegrityViolationException("duplicate key (order_id)"));
        when(paymentService.isCharged(event.orderId())).thenReturn(true);

        assertThatNoException().isThrownBy(() -> listener.onOrderCreated(event, 0, 0L));
    }

    @Test
    void rethrowsAnyOtherDatabaseError() {
        // Some other constraint failed (here: customer id too long), and no payment exists.
        // Before the fix this was logged as a duplicate and the order was never charged.
        when(paymentService.charge(event))
                .thenThrow(new DataIntegrityViolationException("value too long for type character varying(64)"));
        when(paymentService.isCharged(event.orderId())).thenReturn(false);

        assertThatThrownBy(() -> listener.onOrderCreated(event, 0, 0L))
                .isInstanceOf(DataIntegrityViolationException.class);
    }
}
