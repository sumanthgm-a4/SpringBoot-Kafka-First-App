package com.sum.kafka_first_application.kafka;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.TopicPartition;
import org.springframework.stereotype.Service;

@Service
public class KafkaBulkConsumer {
    private static final Logger log = LoggerFactory.getLogger(KafkaConsumer.class);

    @KafkaListener(
        // topics = {"multi-partition-topic"}, 
        // groupId = "myGroup",
        topicPartitions = {@TopicPartition(topic = "multi-partition-topic", partitions = {"3"})}
    )
    public void consumeMessage(String message) {
        log.info(String.format("Message received -> %s", message));
    }
}
