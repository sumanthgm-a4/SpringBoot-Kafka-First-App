package com.sum.kafka_first_application.kafka;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Service;

import com.sum.kafka_first_application.model.User;

@Service
public class KafkaJsonProducer {

    @Autowired
    private KafkaTemplate<String,User> kafkaTemplate;

    public void sendMessage(User user) {
        Message<User> message = MessageBuilder
            .withPayload(user)
            .setHeader(KafkaHeaders.TOPIC, "orders-json-topic")
            .build();
        
        // This method is Asynchronous
        // Returns a CompletableFuture<SendResult<T1, T2>>
        // To make it blocking use send(message).get()
        kafkaTemplate.send(message);
    }
}
