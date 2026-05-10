package com.sum.kafka_first_application.kafka;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class KafkaBulkProducer {

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    // Specify the specific partition to send the data to
    // Use the overloaded send(topic, partition, key, data) method
    public void sendMessageToMultiPartitionTopic(String message) {
        kafkaTemplate.send("multi-partition-topic", 3, null, message);
        kafkaTemplate.send("multi-partition-topic", 4, null, message);
        kafkaTemplate.send("multi-partition-topic", 1, null, message);
    }
}
