package com.sum.kafka_first_application.controller;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.sum.kafka_first_application.kafka.KafkaBulkProducer;
import com.sum.kafka_first_application.kafka.KafkaProducer;

@RestController
@RequestMapping("/api/v1/kafka")
public class KafkaController {

    @Autowired
    private KafkaProducer kafkaProducer;

    @Autowired
    private KafkaBulkProducer kafkaBulkProducer;

    @GetMapping("/publish")
    public ResponseEntity<String> publish(@RequestParam("message") String message) {
        kafkaProducer.sendMessage(message);
        return new ResponseEntity<>("Message published to the topic successfully", HttpStatus.OK);
    }

    @GetMapping("/publish-bulk")
    public ResponseEntity<String> publishBulk(@RequestParam("message") String message) {
        for (int i = 0; i < 100; i ++) {
            kafkaBulkProducer.sendMessageToMultiPartitionTopic(message + " : " + i);
        }
        return new ResponseEntity<>("Message published to the topic successfully", HttpStatus.OK);
    }
}
