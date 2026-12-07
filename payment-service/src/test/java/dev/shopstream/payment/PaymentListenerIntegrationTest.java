package dev.shopstream.payment;

import dev.shopstream.payment.domain.Payment;
import dev.shopstream.payment.domain.PaymentRepository;
import dev.shopstream.payment.domain.PaymentService;
import dev.shopstream.payment.domain.PaymentStatus;
import dev.shopstream.payment.event.OrderCreated;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;

@SpringBootTest
@Testcontainers
class PaymentListenerIntegrationTest {

    @Container
    @ServiceConnection
    static KafkaContainer kafka = new KafkaContainer("apache/kafka:4.1.1");

    @Container
    @ServiceConnection
    static PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:17");

    @MockitoSpyBean
    PaymentService paymentService;

    @Autowired
    PaymentRepository paymentRepository;

    @Test
    void chargesAnOrderFromOrderEvents() throws Exception {
        UUID orderId = UUID.randomUUID();

        send(orderId);

        verify(paymentService, timeout(20_000)).charge(argThat((OrderCreated e) ->
                e.orderId().equals(orderId)
                        && e.customerId().equals("c-1")
                        && e.quantity() == 2
                        && e.totalAmount().compareTo(new BigDecimal("59.98")) == 0));
        assertThat(awaitPayments(orderId))
                .singleElement()
                .satisfies(p -> {
                    assertThat(p.getStatus()).isEqualTo(PaymentStatus.CHARGED);
                    assertThat(p.getAmount()).isEqualByComparingTo("59.98");
                });
    }

    @Test
    void chargesAnOrderOnlyOnceWhenTheSameEventArrivesTwice() throws Exception {
        UUID orderId = UUID.randomUUID();

        // Kafka is at-least-once: simulate a redelivery by sending the same event twice.
        send(orderId);
        send(orderId);

        // The listener handles both deliveries...
        verify(paymentService, timeout(20_000).times(2))
                .charge(argThat((OrderCreated e) -> e.orderId().equals(orderId)));
        // ...but only one payment exists, even after the second delivery has had time to finish.
        awaitPayments(orderId);
        Thread.sleep(2_000);
        assertThat(paymentsFor(orderId)).hasSize(1);
    }

    @Test
    void neverChargesAnOrderWithoutAnAmount() throws Exception {
        UUID orderId = UUID.randomUUID();

        // A poison message: valid JSON, but totalAmount is missing, so it can never be charged.
        sendJson(orderId, """
                {"orderId":"%s","customerId":"c-1","productId":"p-42","quantity":2,
                 "createdAt":"2026-12-04T10:00:00Z"}
                """.formatted(orderId));

        // charge() throws InvalidOrderEventException on every attempt.
        // Spring Kafka's default error handler (DefaultErrorHandler) tries a failing record 10 times
        // (the first attempt + 9 retries, no wait between them), then logs an ERROR and skips it.
        verify(paymentService, timeout(20_000).times(10))
                .charge(argThat((OrderCreated e) -> e.orderId().equals(orderId)));
        assertThat(paymentsFor(orderId)).isEmpty();
    }

    // Mockito records the call when charge() starts, so wait until its transaction has committed.
    private List<Payment> awaitPayments(UUID orderId) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 10_000;
        while (System.currentTimeMillis() < deadline) {
            List<Payment> payments = paymentsFor(orderId);
            if (!payments.isEmpty()) {
                return payments;
            }
            Thread.sleep(200);
        }
        return List.of();
    }

    private List<Payment> paymentsFor(UUID orderId) {
        return paymentRepository.findAll().stream()
                .filter(p -> p.getOrderId().equals(orderId))
                .toList();
    }

    private static void send(UUID orderId) throws Exception {
        // The same JSON that order-service publishes (no type headers).
        sendJson(orderId, """
                {"orderId":"%s","customerId":"c-1","productId":"p-42","quantity":2,
                 "totalAmount":59.98,"createdAt":"2026-12-04T10:00:00Z"}
                """.formatted(orderId));
    }

    private static void sendJson(UUID orderId, String json) throws Exception {
        try (var producer = new KafkaProducer<String, String>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class))) {
            producer.send(new ProducerRecord<>("order-events", orderId.toString(), json)).get();
        }
    }
}
