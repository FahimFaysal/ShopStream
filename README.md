# ShopStream

An event-driven order platform for an online shop, built with **Java 21, Spring Boot 4 and Apache Kafka**.

Services never call each other over REST. Customers talk to the order service over HTTP, and everything after that (payment, stock, email, analytics) happens through Kafka events. The project is built milestone by milestone to cover the Kafka patterns used in real production systems: keys and ordering, consumer groups, idempotent consumers, schemas, sagas, the transactional outbox, retries and dead letter topics, exactly-once processing and Kafka Streams.

## Status

| Milestone | What it adds | Status |
| --- | --- | --- |
| 1 | 3-broker Kafka cluster (KRaft), order-service REST API, `OrderCreated` producer | Done |
| 2 | Payment and notification consumers, consumer groups, rebalancing | Done |
| 3 | Reliable delivery: `acks=all`, idempotent producer, idempotent consumer | Done |
| 4 | Avro schemas with Schema Registry, schema evolution | In progress (Schema Registry running) |
| 5 | Inventory service and an event-driven saga with compensation | Planned |
| 6 | Transactional outbox with Debezium (Kafka Connect, CDC) | Planned |
| 7 | Retry topics, dead letter topic, poison pill handling | Planned |
| 8 | Exactly-once consume-process-produce with Kafka transactions | Planned |
| 9 | Kafka Streams analytics: windows, joins, state stores, interactive queries | Planned |
| 10 | Monitoring: Prometheus, Grafana, consumer lag, replay | Planned |
| 11 | Security: SASL/SCRAM and ACLs | Optional |

## Architecture (target)

Five services. None of them call each other directly: each one only reacts to events and publishes new ones.

```mermaid
flowchart LR
    C([Customer]) -- "POST /orders (REST)" --> OS[order-service]

    OS -- OrderCreated --> OE[(order-events)]
    OE --> INV[inventory-service]
    OE --> NS[notification-service]
    OE --> AN[analytics-service]

    INV -- "StockReserved / StockRejected" --> IE[(inventory-events)]
    IE --> PAY[payment-service]
    IE --> OS

    PAY -- "PaymentSucceeded / PaymentFailed" --> PE[(payment-events)]
    PE --> OS
    PE --> INV
    PE --> NS
```

Boxes are services, cylinders are Kafka topics. An arrow into a topic means "produces", an arrow out of a topic means "consumes".

### Full journey of one order

**Happy path:** stock is available and payment succeeds.

```mermaid
sequenceDiagram
    autonumber
    actor C as Customer
    participant OS as order-service
    participant K as Kafka
    participant INV as inventory-service
    participant PAY as payment-service
    participant NS as notification-service

    C->>OS: POST /orders
    OS->>OS: save order (status CREATED)
    OS->>K: OrderCreated (order-events)
    OS-->>C: 201 Created (does not wait for payment)
    K->>INV: OrderCreated
    INV->>INV: reserve stock
    INV->>K: StockReserved (inventory-events)
    K->>PAY: StockReserved
    PAY->>PAY: charge customer
    PAY->>K: PaymentSucceeded (payment-events)
    K->>OS: PaymentSucceeded
    OS->>OS: status = CONFIRMED
    K->>NS: PaymentSucceeded
    NS->>C: email "Your order is confirmed"
```

**Payment fails:** the saga undoes the earlier step (compensation).

```mermaid
sequenceDiagram
    autonumber
    participant OS as order-service
    participant K as Kafka
    participant INV as inventory-service
    participant PAY as payment-service
    participant NS as notification-service

    OS->>K: OrderCreated
    K->>INV: OrderCreated
    INV->>K: StockReserved
    K->>PAY: StockReserved
    PAY->>PAY: charge fails (card declined)
    PAY->>K: PaymentFailed
    K->>OS: PaymentFailed
    OS->>OS: status = CANCELLED
    K->>INV: PaymentFailed
    INV->>INV: release reserved stock
    K->>NS: PaymentFailed
    NS-->>NS: email "Payment failed, order cancelled"
```

**Out of stock:** inventory publishes `StockRejected`, order-service marks the order `CANCELLED`, and payment is never attempted.

In words:

1. The customer places an order. **order-service** saves it with status `CREATED`, publishes `OrderCreated` and answers the customer right away.
2. **inventory-service** consumes `OrderCreated` and reserves the stock, then publishes `StockReserved` (or `StockRejected` when out of stock).
3. **payment-service** consumes `StockReserved`, charges the customer and publishes `PaymentSucceeded` or `PaymentFailed`.
4. **order-service** consumes the result: `CONFIRMED` on success, `CANCELLED` on failure.
5. On `PaymentFailed`, **inventory-service** releases the reserved stock. This is a choreography-based **saga** with compensation.
6. **notification-service** emails the customer about the outcome.
7. **analytics-service** counts live sales from the same events with Kafka Streams.

Every service can be both a producer and a consumer: order-service starts the flow and also finishes it.

### Topics

| Topic | Key | Produced by | Consumed by |
| --- | --- | --- | --- |
| `order-events` | `orderId` | order-service | inventory, notification, analytics |
| `inventory-events` | `orderId` | inventory-service (`StockReserved`, `StockRejected`) | payment-service, order-service |
| `payment-events` | `orderId` | payment-service (`PaymentSucceeded`, `PaymentFailed`) | order-service, inventory-service, notification |

Every topic uses `orderId` as the key, so all events for one order land in the same partition and are processed in order.

## Tech stack

- Java 21, Spring Boot 4.1, Spring for Apache Kafka, Gradle (multi-module)
- Apache Kafka 4.1 (3 brokers, KRaft mode, replication factor 3, `min.insync.replicas=2`)
- Confluent Schema Registry 8.1 (Avro schemas, compatibility checks)
- PostgreSQL 17, Flyway
- JUnit 5, Testcontainers (real Kafka and PostgreSQL in tests)
- Docker Compose, Kafka UI

## Run it locally

Requirements: Java 21 and Docker.

```bash
docker compose up -d                      # Kafka (3 brokers), Schema Registry, Kafka UI, PostgreSQL (order-db, payment-db)
./gradlew test                            # runs tests with Testcontainers
./gradlew :order-service:bootRun          # order-service on http://localhost:8081
./gradlew :payment-service:bootRun        # in a second terminal
./gradlew :notification-service:bootRun   # in a third terminal
```

> Until milestone 5 adds inventory-service, payment-service reads `OrderCreated` straight from `order-events`.

Place an order:

```bash
curl -s -X POST localhost:8081/orders -H 'Content-Type: application/json' \
  -d '{"customerId":"c-1","productId":"p-42","quantity":2,"totalAmount":59.98}'
```

Kafka UI: http://localhost:8080 (the "Schema Registry" menu lists all schemas)

Schema Registry REST API: http://localhost:8085 (port 8081 is taken by order-service)

```bash
curl -s localhost:8085/subjects          # all registered schemas, [] at the start
curl -s localhost:8085/config            # default compatibility rule: BACKWARD
```

### Useful Docker commands

Run these from the project folder (where `docker-compose.yml` is).

| Command | What it does |
| --- | --- |
| `docker compose up -d` | Start everything in the background |
| `docker compose ps` | Show which containers are running |
| `docker compose logs -f kafka-1` | Follow one container's logs (Ctrl+C to stop following) |
| `docker compose stop` | Stop all containers, keep them for a quick restart |
| `docker compose start` | Start stopped containers again |
| `docker compose down` | Stop and remove the containers (Kafka and DB data is lost, no volumes yet) |
| `docker compose restart kafka-2` | Restart one container |
| `docker compose stop kafka-2` | Simulate a broker failure |

Kafka command-line tools run inside a broker container. Inside the container, connect to the internal listener `kafka-1:29092`: the `localhost:9092` address is meant for apps on your laptop, and it would send the tool to `localhost:9093` and `localhost:9094`, which do not exist inside the container.

```bash
# list topics
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:29092 --list

# partitions of a topic: leader, replicas and in-sync replicas (ISR)
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:29092 \
  --describe --topic order-events

# read every event in a topic from the beginning, with keys (Ctrl+C to stop)
docker exec -it kafka-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka-1:29092 \
  --topic order-events --from-beginning --property print.key=true

# which broker is the active controller (KRaft)
docker exec kafka-1 /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server kafka-1:29092 \
  describe --status

# consumer groups and their lag (from milestone 2)
docker exec kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka-1:29092 \
  --describe --all-groups
```

Open a SQL shell on the order database:

```bash
docker exec -it order-db psql -U shopstream -d orders -c "select id, status, created_at from orders;"
docker exec -it payment-db psql -U shopstream -d payments -c "select order_id, amount, status from payments;"
```

Replay every order to payment-service (stop payment-service first). Each order is still charged only once:

```bash
docker exec kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka-1:29092 \
  --group payment-service --topic order-events --reset-offsets --to-earliest --execute
```

## Project structure

```
shopstream/
  docker-compose.yml     # local infrastructure
  order-service/         # REST API + OrderCreated producer
  payment-service/       # consumes OrderCreated, charges each order exactly once (idempotent consumer)
  notification-service/  # consumes OrderCreated (group notification-service)
  (inventory and analytics services are added in later milestones)
```

## How this project was built

I used an AI coding assistant (Claude) as a pair programmer for parts of the code, tests and documentation. I direct the work milestone by milestone, review every change, and run the tests and failure scenarios myself.
