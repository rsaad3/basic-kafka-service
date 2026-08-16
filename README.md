# Basic Kafka Service

A simple Java application demonstrating the basic usage of **Apache Kafka Producer and Consumer APIs**.

This project runs Kafka locally using Docker Compose and provides **Kafka UI** for monitoring topics, messages, partitions, and consumer groups.

## 🚀 Technologies

- Java 17
- Apache Kafka
- Kafka Java Client 3.7.0
- Maven
- Docker & Docker Compose
- Kafka UI


## 📋 Project Overview

The project demonstrates a basic Kafka messaging flow:

```text
                   ┌──────────────────┐
                   │ Kafka Producer   │
                   │   Java App       │
                   └────────┬─────────┘
                            │
                            │ Message
                            ▼
                   ┌──────────────────┐
                   │     Kafka        │
                   │                  │
                   │   demo-topic     │
                   └────────┬─────────┘
                            │
                            │ Message
                            ▼
                   ┌──────────────────┐
                   │ Kafka Consumer   │
                   │   Java App       │
                   └──────────────────┘

                   ┌──────────────────┐
                   │    Kafka UI      │
                   │   localhost:8080 │
                   └──────────────────┘
```

The producer sends messages to the `demo-topic` topic, while the consumer listens to the same topic using the `demo-consumer-group` consumer group.

---

## 📁 Project Structure

```text
basic-kafka-service/
│
├── docker-compose.yml
├── pom.xml
├── README.md
│
└── src/
    └── main/
        └── java/
            └── com/
                └── example/
                    ├── KafkaProducerApp.java
                    └── KafkaConsumerApp.java
```

---

## ⚙️ Prerequisites

Make sure the following are installed:

- **Java 17+**
- **Maven 3.8+**
- **Docker**
- **Docker Compose**

Verify the installations:

```bash
java -version
mvn -version
docker --version
docker compose version
```

---

# 🐳 Start Kafka

The project uses Docker Compose to start:

1. Apache Kafka
2. Kafka UI

Start the containers:

```bash
docker compose up -d
```

Check that the containers are running:

```bash
docker compose ps
```

You should see:

```text
kafka
kafka-ui
```

To view the Kafka container logs:

```bash
docker compose logs -f kafka
```

---

# 🖥️ Kafka UI

Kafka UI is available at:

```text
http://localhost:8080
```

From Kafka UI you can inspect:

- Kafka cluster
- Topics
- Messages
- Partitions
- Consumer groups
- Consumer offsets
- Brokers

The configured Kafka cluster is:

```text
local-cluster
```

---

# 📌 Kafka Configuration

Kafka is configured using **KRaft mode**, so no ZooKeeper is required.

The Docker Compose configuration uses:

```text
Kafka Broker/Controller
        │
        ├── Internal: kafka:29092
        │
        └── Host: localhost:9092
```

The Java applications connect to Kafka using:

```text
localhost:9092
```

Kafka UI connects internally through:

```text
kafka:29092
```

This is possible because Kafka is configured with separate internal and external listeners.

---

# 📬 Kafka Topic

The producer and consumer use the following topic:

```text
demo-topic
```

The producer creates messages with:

```text
Key:   key-0
Value: Hello Kafka Message 0
```

Then:

```text
Key:   key-1
Value: Hello Kafka Message 1
```

And so on.

The topic does not need to be manually created for this basic example if Kafka's automatic topic creation is enabled.

You can also create it manually if required:

```bash
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh \
  --create \
  --topic demo-topic \
  --bootstrap-server localhost:9092
```

---

# 📤 Kafka Producer

`KafkaProducerApp` demonstrates how to create a Kafka producer and publish messages.

The producer connects to:

```text
localhost:9092
```

It uses:

```java
StringSerializer
```

for both the message key and value.

Example message:

```java
ProducerRecord<String, String> record =
        new ProducerRecord<>("demo-topic", key, value);
```

Messages are sent asynchronously:

```java
producer.send(record, (metadata, exception) -> {
    ...
});
```

After a successful send, the application prints:

```text
Sent: Hello Kafka Message 0 -> Partition: 0, Offset: 0
```

The application waits approximately **2 seconds** between messages.

Press **ENTER** to stop the producer.

---

# 📥 Kafka Consumer

`KafkaConsumerApp` demonstrates how to consume messages from Kafka.

The consumer connects to:

```text
localhost:9092
```

and belongs to:

```text
demo-consumer-group
```

It subscribes to:

```text
demo-topic
```

The consumer is configured with:

```text
auto.offset.reset = earliest
```

This means that if the consumer group has no previously committed offset, it starts consuming from the earliest available message.

Example output:

```text
Waiting for incoming messages...

Received -> Key: key-0 | Value: Hello Kafka Message 0 | Partition: 0 | Offset: 0
Received -> Key: key-1 | Value: Hello Kafka Message 1 | Partition: 0 | Offset: 1
Received -> Key: key-2 | Value: Hello Kafka Message 2 | Partition: 0 | Offset: 2
```

---

# ▶️ Run the Application

## 1. Start Kafka

From the project root:

```bash
docker compose up -d
```

Wait until Kafka is running.

You can verify it with:

```bash
docker compose ps
```

---

## 2. Build the Project

Run:

```bash
mvn clean package
```

---

## 3. Start the Consumer

The Maven `exec-maven-plugin` is currently configured for the producer, so the consumer can be started directly from your IDE.

### IntelliJ IDEA

Run:

```text
KafkaConsumerApp
```

from:

```text
src/main/java/com/example/KafkaConsumerApp.java
```

You should see:

```text
Waiting for incoming messages...
```

---

## 4. Start the Producer

Run:

```bash
mvn exec:java
```

The producer will start sending messages every approximately 2 seconds.

Example:

```text
Sent: Hello Kafka Message 0 -> Partition: 0, Offset: 0

Press ENTER to stop, or wait 2 seconds to continue...
No input. Continuing...

Sent: Hello Kafka Message 1 -> Partition: 0, Offset: 1

Press ENTER to stop, or wait 2 seconds to continue...
No input. Continuing...
```

At the same time, the consumer should receive the messages:

```text
Received -> Key: key-0 | Value: Hello Kafka Message 0 | Partition: 0 | Offset: 0
Received -> Key: key-1 | Value: Hello Kafka Message 1 | Partition: 0 | Offset: 1
```

---

# 🔎 Verify Messages Using Kafka UI

Open:

```text
http://localhost:8080
```

Then:

1. Open `local-cluster`
2. Navigate to **Topics**
3. Open `demo-topic`
4. View the produced messages

You should see messages similar to:

```text
key-0 → Hello Kafka Message 0
key-1 → Hello Kafka Message 1
key-2 → Hello Kafka Message 2
```

You can also inspect the consumer group:

```text
demo-consumer-group
```

and view its consumer/offset information.

---

# 🧪 Kafka CLI Commands

### List topics

```bash
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh \
  --list \
  --bootstrap-server localhost:9092
```

### Describe the topic

```bash
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh \
  --describe \
  --topic demo-topic \
  --bootstrap-server localhost:9092
```

### Consume messages directly using Kafka CLI

```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --topic demo-topic \
  --bootstrap-server localhost:9092 \
  --from-beginning
```

---

# 🛑 Stop Kafka

Stop the containers:

```bash
docker compose down
```

To remove the containers and associated resources:

```bash
docker compose down -v
```

> `-v` removes Docker volumes. Use it when you want to start with a clean Kafka environment.

---

# 🧠 Kafka Concepts Demonstrated

This project provides a basic introduction to several Kafka concepts:

| Concept | Demonstrated |
|---|---|
| Kafka Broker | ✅ |
| KRaft Mode | ✅ |
| Producer | ✅ |
| Consumer | ✅ |
| Topic | ✅ |
| Message Key | ✅ |
| Message Value | ✅ |
| Partition | ✅ |
| Offset | ✅ |
| Consumer Group | ✅ |
| Serialization | ✅ |
| Deserialization | ✅ |
| Asynchronous Producer | ✅ |
| Kafka UI | ✅ |
| Docker Compose | ✅ |

---

# 🔄 Message Flow

The complete flow is:

```text
KafkaProducerApp
       │
       │ ProducerRecord
       ▼
   localhost:9092
       │
       ▼
  Kafka Broker
       │
       ▼
   demo-topic
       │
       │ Consumer Poll
       ▼
KafkaConsumerApp
       │
       ▼
Console Output
```

---

# 📦 Maven Dependencies

The project uses the official Apache Kafka client:

```xml
<dependency>
    <groupId>org.apache.kafka</groupId>
    <artifactId>kafka-clients</artifactId>
    <version>3.7.0</version>
</dependency>
```

---

# 🚧 Possible Improvements

This project intentionally keeps the implementation simple. Possible next steps include:

- Spring Boot + Spring Kafka
- Kafka Producer configuration
- Kafka Consumer configuration
- Multiple partitions
- Multiple consumer instances
- Consumer group rebalancing
- Manual offset management
- Error handling and retries
- Dead Letter Topics
- JSON message serialization
- Avro / Schema Registry
- Kafka transactions
- Idempotent producers
- Kafka security
- SASL/SSL authentication
- Monitoring with Prometheus and Grafana
- Integration tests using Testcontainers

---