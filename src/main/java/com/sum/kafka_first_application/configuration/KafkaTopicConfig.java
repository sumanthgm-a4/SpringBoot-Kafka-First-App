package com.sum.kafka_first_application.configuration;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    // Create topics like this
    @Bean
    public NewTopic kafkaTopic() {
        return TopicBuilder.name("orders-topic")
            // .partitions(3)
            .build();
    }

    @Bean
    public NewTopic kafkaJsonTopic() {
        return TopicBuilder.name("orders-json-topic")
            // .partitions(3)
            .build();
    }

    // Or manually create topics
    // /opt/kafka/bin/kafka-topics.sh \
    //     --bootstrap-server localhost:9092 \
    //     --create \
    //     --topic multi-partition-topic \
    //     --partitions 5 \
    //     --replication-factor 1
}
