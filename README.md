# Spring Boot Kafka

Simple guide for working with Kafka in Spring Boot.

---

## What is Kafka?

Kafka is a distributed event streaming platform.

Applications:

- Produce messages
- Consume messages
- Store streams of events/messages

---

## Run Kafka Container

```bash
docker run -d \
--name kafka \
-p 9092:9092 \
apache/kafka:latest
```

---

## Spring Kafka Dependency

### Gradle

```gradle
implementation 'org.springframework.kafka:spring-kafka'
```

---

### application.yml

```yaml
spring:
    kafka:
        bootstrap-servers:
            - localhost:9092

        consumer:
            group-id: <consumer group name>
            auto-offset-reset: earliest

            key-deserializer: org.apache.kafka.common.serialization.StringDeserializer

            value-deserializer: org.springframework.kafka.support.serializer.JsonDeserializer

            properties:
                spring.json.trusted.packages: "*"

        producer:
            key-serializer: org.apache.kafka.common.serialization.StringSerializer

            value-serializer: org.springframework.kafka.support.serializer.JsonSerializer
```

---

## Topic Creation

Define a `NewTopic` bean.

Spring Boot automatically creates the topic on startup.

```java
@Bean
public NewTopic topic() {
    return TopicBuilder
            .name("my-topic")
            .build();
}
```

---

## Producer Flow

```mermaid
flowchart LR

A[Controller]
--> B[Kafka Producer]
--> C[KafkaTemplate.send]
--> D[Serializer]
--> E[Kafka Broker]
--> F[Topic]
```

---

## Consumer Flow

```mermaid
flowchart LR

A[Kafka Broker]
--> B[Topic]
--> C[Consumer Poll]
--> D[Deserializer]
--> E["@KafkaListener"]
```

---

## Simple Producer

```java
kafkaTemplate.send("my-topic", message);
```

---

## JSON Producer

```java
kafkaTemplate.send("json-topic", user);
```

---

## Simple Consumer

```java
@KafkaListener(
        topics = "my-topic",
        groupId = "myGroup")
public void consume(String message) {

    System.out.println(message);
}
```

---

## JSON Consumer

```java
@KafkaListener(
        topics = "json-topic",
        groupId = "myGroup")
public void consume(User user) {

    System.out.println(user);
}
```

### When you put:

```java
@KafkaListener(topics = "my-topic")
public void consume(String message) {

}
```

Spring Boot automatically:
- Creates a Kafka consumer internally
- Subscribes it to the topic
- Starts polling Kafka continuously
- Deserializes messages
- Invokes your method whenever messages arrive

You do NOT manually create:
```java
KafkaConsumer<String, String>
```
like in plain Kafka Java.

Internally it works like:
```java
while(true) {
    records = consumer.poll()
    for(record : records) {
        invokeYourMethod(record)
    }
}
```

---

## Controllers

Your controllers call producer methods like:

```java
producer.sendMessage(message);
```

and

```java
jsonProducer.sendMessage(user);
```

Your current code already contains them.

---

## Serializers and Deserializers

Kafka internally only understands:

```text
byte[]
```

Everything must be converted to bytes before sending.

---

### Serializer

Converts:

```text
Java Object -> bytes
```

Used by producers.

Example:

```java
StringSerializer
JsonSerializer
```

Configured here:

```yaml
producer:
    key-serializer: org.apache.kafka.common.serialization.StringSerializer

    value-serializer: org.springframework.kafka.support.serializer.JsonSerializer
```

---

### Deserializer

Converts:

```text
bytes -> Java Object
```

Used by consumers.

Example:

```java
StringDeserializer
JsonDeserializer
```

Configured here:

```yaml
consumer:
    key-deserializer: org.apache.kafka.common.serialization.StringDeserializer

    value-deserializer: org.springframework.kafka.support.serializer.JsonDeserializer
```

---

### Why JsonSerializer?

Without it:

```text
Kafka cannot understand Java objects
```

With `JsonSerializer`:

```java
User
```

becomes:

```json
{
  "name":"Sumanth"
}
```

before sending.

---

### Why JsonDeserializer?

It converts incoming JSON back into:

```java
User object
```

---
```
spring.json.trusted.packages
```
Controls which classes are allowed during JSON deserialization.

```yaml
spring.json.trusted.packages: "*"
```

means:

```text
Trust all packages
```

Production apps usually specify exact packages instead of `*`.

---

## What does send() return?

```java
CompletableFuture<SendResult<K, V>>
```

Example:

```java
CompletableFuture<SendResult<String, String>> future =
        kafkaTemplate.send("my-topic", message);
```

---

### Why CompletableFuture?

Kafka sending is asynchronous.

```mermaid
sequenceDiagram

participant App
participant Kafka
participant Broker

App->>Kafka: send()
Kafka->>Broker: send message
App-->>App: continue execution
Broker-->>Kafka: acknowledgement
Kafka-->>App: CompletableFuture completed
```

Your thread does NOT wait immediately for Kafka response.

---

### Handling Success / Failure

```java
kafkaTemplate.send("my-topic", message)
        .whenComplete((result, ex) -> {
            if (ex == null) {
                System.out.println(
                    result.getRecordMetadata().offset());
            } else {
                System.out.println(
                    ex.getMessage());
            }
        });
```
Or use exceptionally to handle exceptions alone
```java
kafkaTemplate.send("my-topic", message)
        .exceptionally(ex -> {
            System.out.println(ex.getMessage());
            return null;
        });
```

---

## Offsets

Every message gets a number.

Example:

```text
Offset 0 -> Hello
Offset 1 -> Kafka
Offset 2 -> Spring
```

Consumers track which offsets were already read.

---

### auto-offset-reset

```yaml
auto-offset-reset: earliest
```

If consumer group has no committed offsets:

```text
Read from beginning
```

---

### earliest vs latest

| Value | Meaning |
|---|---|
| earliest | Read old + new messages |
| latest | Read only new messages |

---

## Consumer Groups

Consumers with same group id:

```yaml
group-id: myGroup
```

share partitions.

One partition can only be consumed by ONE consumer inside a group.

---

## Kafka Message Flow

```mermaid
flowchart LR

A[REST Request]
--> B[Controller]
--> C[Producer]
--> D[KafkaTemplate.send]
--> E[Serializer]
--> F[Broker]
--> G[Topic]
--> H[Consumer Poll]
--> I[Deserializer]
--> J["@KafkaListener"]
```
---

## Specific Partition Routing


### Producer Side

Send messages to specific partitions using:

```java
kafkaTemplate.send(topic, partition, key, value);
```

Example:

```java
kafkaTemplate.send(
    "multi-partition-topic",
    3,
    null,
    message
);
```

Send to multiple partitions:

```java
kafkaTemplate.send("multi-partition-topic", 3, null, message);

kafkaTemplate.send("multi-partition-topic", 4, null, message);

kafkaTemplate.send("multi-partition-topic", 1, null, message);

kafkaTemplate.send("another-topic", 1, null, message);

kafkaTemplate.send("another-topic", 3, null, message);
```

---

### Consumer Side

Consume only specific partitions using:

```java
@TopicPartition
```

Example:

```java
@KafkaListener(
    topicPartitions = {
        @TopicPartition(
            topic = "multi-partition-topic",
            partitions = {"3"}
        )
    }
)
public void consume(String message) {

    System.out.println(message);
}
```

Consume multiple partitions:

```java
@KafkaListener(
    topicPartitions = {
        @TopicPartition(
            topic = "multi-partition-topic",
            partitions = {"1", "3", "4"}
        )
    }
)
public void consume(String message) {

    System.out.println(message);
}
```

Consume Specific Partitions From Multiple Topics:

```java
@KafkaListener(
    topicPartitions = {

        @TopicPartition(
            topic = "multi-partition-topic",
            partitions = {"1", "3", "4"}
        ),

        @TopicPartition(
            topic = "orders-topic",
            partitions = {"0", "2"}
        ),

        @TopicPartition(
            topic = "payments-topic",
            partitions = {"1"}
        )
    }
)
public void consume(String message) {

    System.out.println(message);
}
```

The above consumer ONLY reads from:

```text
multi-partition-topic -> 1,3,4
orders-topic -> 0,2
payments-topic -> 1
```

All other partitions are ignored.

---

### Flow

```mermaid
flowchart LR

A[Producer]
--> B[Partition 3]

A --> C[Partition 4]

A --> D[Partition 1]

B --> E[Specific Consumer]

C --> E

D --> E
```

---

### Why Use Specific Partition Routing?

Useful for:

- Ordering guarantees
- Priority queues
- Region-based routing
- User-based sharding
- Dedicated consumers
- Parallel processing

---

### Important

If you manually specify partitions:

```text
Kafka WILL NOT auto-distribute messages
```
YOU are responsible for routing logic.

If partitions aren't specified, Kafka will take care of the routing and distributing of the messages.

---
## Kafka Retry + DLT 

When a consumer fails, Spring Kafka can automatically retry processing and finally send the message to a Dead Letter Topic (DLT) if it still fails.

Kafka alone does NOT retry messages.

So Spring Kafka adds:

- 🔁 Retry = temporary failures (timeouts, DB issues)
- ☠️ DLT = permanently failed messages
---

### Retry using @RetryableTopic

This is the easiest way to enable retry + DLT.
```java
@RetryableTopic(
        attempts = "4",
        backoff = @Backoff(
                delay = 2000,
                multiplier = 2.0
        ),
        include = {RuntimeException.class},
        exclude = {IllegalArgumentException.class},
        dltTopicSuffix = "-dlt"
)
@KafkaListener(topics = "multi-partition-topic", groupId = "myGroup")
public void consume(String message) {
    // suppose the message processing fails at some point
}
```
### What this means
- attempts = 4
```
1 original + 3 retries
```

- backoff
```
retry delay = 2s → 4s → 8s (exponential)
```

- include
Only these exceptions trigger retry:
```java
RuntimeException.class
```

- exclude
These go directly to DLT (no retry):
```java
IllegalArgumentException.class
```
---
### ☠️ Dead Letter Topic (DLT)

Spring automatically creates:
```
multi-partition-topic-dlt
```

If all retries fail → message goes here.

---
### Consuming DLT messages

You have 2 options:

- Option 1: @DltHandler (cleanest)
```java
@DltHandler
public void dltHandler(String message) {
    System.out.println("DLT Message: " + message);
}
```
 
- Option 2: normal KafkaListener
```java
@KafkaListener(
        topics = "multi-partition-topic-dlt",
        groupId = "dlt-group"
)
public void consumeDlt(String message) {
    System.out.println("DLT: " + message);
}
```
---
### Full Retry + DLT Flow
```mermaid
flowchart LR

A[Producer] --> B[Kafka Topic]

B --> C["@KafkaListener Consumer"]

C -->|Success| D[Done ✔]

C -->|Fail| R[Retry Topic]

R -->|scheduled retry| C

C -->|final failure| L[DLT Topic ☠]

L --> I["@DltHandler"]
```

### Internal Working (simple view)
```
Original Topic
    ↓ fail
Retry Topic (delay + backoff)
    ↓ fail
Retry Topic (next stage)
    ↓ fail
DLT Topic
```
---
### Key behavior rules
Retry happens only if:
- exception is NOT excluded
- attempts not exhausted    
Offset behavior:
- not committed until success or DLT transfer   
DLT happens when:
- retries exhausted OR
- exception excluded from retry
---
### Mental model (simple)
```
Kafka = storage engine
Spring Kafka = retry + failure manager
Retry topic = temporary parking
DLT = dead storage / audit zone
```
---

## Summary

Main Spring Kafka pieces:

- KafkaTemplate
- @KafkaListener
- Topics
- Consumer Groups
- Serializers
- Deserializers
- Offsets
- Retry
- DLT

Kafka stores everything as bytes internally.