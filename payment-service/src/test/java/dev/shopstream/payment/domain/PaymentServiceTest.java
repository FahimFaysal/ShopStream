package dev.shopstream.payment.domain;

import dev.shopstream.payment.event.OrderCreated;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

/**
 * Plain unit test (no Spring, no Docker): runs in milliseconds.
 */
class PaymentServiceTest {

    private final PaymentRepository paymentRepository = mock(PaymentRepository.class);
    private final PaymentService paymentService = new PaymentService(paymentRepository);

    @Test
    void rejectsAnEventWithoutAnAmount() {
        OrderCreated event = new OrderCreated(UUID.randomUUID(), "c-1", "p-42", 2, null, Instant.now());

        assertThatThrownBy(() -> paymentService.charge(event))
                .isInstanceOf(InvalidOrderEventException.class)
                .hasMessageContaining("totalAmount is missing");
        // Rejected before touching the database.
        verifyNoInteractions(paymentRepository);
    }

    @Test
    void rejectsAnEventWithAZeroAmount() {
        OrderCreated event = new OrderCreated(UUID.randomUUID(), "c-1", "p-42", 2, BigDecimal.ZERO, Instant.now());

        assertThatThrownBy(() -> paymentService.charge(event))
                .isInstanceOf(InvalidOrderEventException.class)
                .hasMessageContaining("totalAmount must be greater than 0");
        verifyNoInteractions(paymentRepository);
    }
}
