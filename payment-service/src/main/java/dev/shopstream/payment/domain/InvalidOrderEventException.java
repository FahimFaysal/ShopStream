package dev.shopstream.payment.domain;

import java.util.List;
import java.util.UUID;

/**
 * An OrderCreated event that can never be charged, however often it is retried
 * (for example the amount is missing). Retrying it again will not help: this is a "poison message".
 *
 * Today Spring Kafka's default error handler retries it a few times, logs an ERROR and skips it.
 * Milestone 7 sends such events to a dead letter topic instead, so nothing is lost.
 */
public class InvalidOrderEventException extends RuntimeException {

    public InvalidOrderEventException(UUID orderId, List<String> problems) {
        super("Invalid OrderCreated event for order " + orderId + ": " + String.join(", ", problems));
    }
}
