package com.sum.kafka_first_application.controller;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.sum.kafka_first_application.kafka.KafkaJsonProducer;
import com.sum.kafka_first_application.model.User;

@RestController
@RequestMapping("/api/v1/kafka")
public class KafkaJsonController {

    @Autowired
    private KafkaJsonProducer kafkaJsonProducer;

    @PostMapping("/json/publish")
    public ResponseEntity<String> publish(@RequestBody User user) {
        kafkaJsonProducer.sendMessage(user);
        return new ResponseEntity<>("JSON Message sent to Kafka topic", HttpStatus.OK);
    }
}
