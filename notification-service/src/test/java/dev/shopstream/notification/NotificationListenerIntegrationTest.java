package dev.shopstream.notification;

import dev.shopstream.notification.domain.NotificationService;
import dev.shopstream.notification.event.OrderCreated;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.math.BigDecimal;
import java.util.Map;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;

@SpringBootTest
@Testcontainers
class NotificationListenerIntegrationTest {

    @Container
    @ServiceConnection
    static KafkaContainer kafka = new KafkaContainer("apache/kafka:4.1.1");

    @MockitoSpyBean
    NotificationService service;

    @Test
    void consumesOrderCreatedJsonFromOrderEvents() throws Exception {
        UUID orderId = UUID.randomUUID();
        // The same JSON that order-service publishes (no type headers).
        String json = """
                {"orderId":"%s","customerId":"c-1","productId":"p-42","quantity":2,
                 "totalAmount":59.98,"createdAt":"2026-12-04T10:00:00Z"}
                """.formatted(orderId);

        try (var producer = new KafkaProducer<String, String>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class))) {
            producer.send(new ProducerRecord<>("order-events", orderId.toString(), json)).get();
        }

        verify(service, timeout(20_000)).sendOrderReceived(argThat((OrderCreated e) ->
                e.orderId().equals(orderId)
                        && e.customerId().equals("c-1")
                        && e.quantity() == 2
                        && e.totalAmount().compareTo(new BigDecimal("59.98")) == 0));
    }
}
