package com.sum.kafka_first_application.kafka;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.annotation.TopicPartition;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Service;

@Service
public class KafkaRetrialConsumer {
    private static final Logger log = LoggerFactory.getLogger(KafkaConsumer.class);

    
    @RetryableTopic(attempts = "4") // Attempts thrice, if still failing -> sends to DLT
    @KafkaListener(
        topicPartitions = {
            @TopicPartition(
                topic = "multi-partition-topic", 
                partitions = {"3"}
            )
        }
    )
    public void consumeMessage(
        String message, 
        @Header(KafkaHeaders.RECEIVED_TOPIC) String topic, 
        @Header(KafkaHeaders.OFFSET) String offset
    ) {
        // Simulate a failed processing of a message
        if (message.contains("10"))
            throw new RuntimeException("Message Consumption is failing here...");
        log.info(String.format("Message received -> %s", message));
    }

    @DltHandler
    public void listenToDLT(
        String message, 
        @Header(KafkaHeaders.RECEIVED_TOPIC) String topic, 
        @Header(KafkaHeaders.OFFSET) String offset 
    ) {
        log.info("DLT Message Received: {}, topic: {}, offset: {}", message, topic, offset);
    }
}
