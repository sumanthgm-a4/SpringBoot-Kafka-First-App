package com.sum.kafka_first_application.kafka;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import com.sum.kafka_first_application.model.User;

@Service
public class KafkaJsonConsumer {
    
    private static final Logger log = LoggerFactory.getLogger(KafkaConsumer.class);

    @KafkaListener(topics = {"orders-json-topic"}, groupId = "myGroup")
    public void consumeMessage(User message) {
        log.info(String.format("JSON Message received -> %s", message.toString()));
    }
}
