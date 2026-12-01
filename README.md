# ShopStream

An event-driven order platform for an online shop, built with **Java 21, Spring Boot 4 and Apache Kafka**.

Services never call each other over REST. Customers talk to the order service over HTTP, and everything after that (payment, stock, email, analytics) happens through Kafka events. The project is built milestone by milestone to cover the Kafka patterns used in real production systems: keys and ordering, consumer groups, idempotent consumers, schemas, sagas, the transactional outbox, retries and dead letter topics, exactly-once processing and Kafka Streams.

## Status

| Milestone | What it adds | Status |
| --- | --- | --- |
| 1 | 3-broker Kafka cluster (KRaft), order-service REST API, `OrderCreated` producer | In progress |
| 2 | Payment and notification consumers, consumer groups, rebalancing | Planned |
| 3 | Reliable delivery: `acks=all`, idempotent producer, idempotent consumer | Planned |
| 4 | Avro schemas with Schema Registry, schema evolution | Planned |
| 5 | Inventory service and an event-driven saga with compensation | Planned |
| 6 | Transactional outbox with Debezium (Kafka Connect, CDC) | Planned |
| 7 | Retry topics, dead letter topic, poison pill handling | Planned |
| 8 | Exactly-once consume-process-produce with Kafka transactions | Planned |
| 9 | Kafka Streams analytics: windows, joins, state stores, interactive queries | Planned |
| 10 | Monitoring: Prometheus, Grafana, consumer lag, replay | Planned |
| 11 | Security: SASL/SCRAM and ACLs | Optional |

## Architecture (target)

```
Customer --HTTP--> order-service --OrderCreated--> [ Kafka ]
                                                     |-> inventory-service  (reserves stock)
                                                     |-> payment-service    (charges the customer)
                                                     |-> notification-service (emails, retries + DLT)
                                                     |-> analytics-service  (Kafka Streams)
```

## Tech stack

- Java 21, Spring Boot 4.1, Spring for Apache Kafka, Gradle (multi-module)
- Apache Kafka 4.1 (3 brokers, KRaft mode, replication factor 3, `min.insync.replicas=2`)
- PostgreSQL 17, Flyway
- JUnit 5, Testcontainers (real Kafka and PostgreSQL in tests)
- Docker Compose, Kafka UI

## Run it locally

Requirements: Java 21 and Docker.

```bash
docker compose up -d                      # Kafka (3 brokers), Kafka UI, PostgreSQL
./gradlew test                            # runs tests with Testcontainers
./gradlew :order-service:bootRun          # order-service on http://localhost:8081
```

Place an order:

```bash
curl -s -X POST localhost:8081/orders -H 'Content-Type: application/json' \
  -d '{"customerId":"c-1","productId":"p-42","quantity":2,"totalAmount":59.98}'
```

Kafka UI: http://localhost:8080

## Project structure

```
shopstream/
  docker-compose.yml     # local infrastructure
  order-service/         # REST API + OrderCreated producer
  (more services are added in later milestones)
```

## How this project was built

I used an AI assistant (Claude) as a pair programmer for scaffolding, explanations and code review. The architecture, the Kafka design decisions and the core Kafka code are my own, and I can explain every line.
