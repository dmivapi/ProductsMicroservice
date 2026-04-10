package com.epam.learn.kafka.productsmicroservice.config;

import jakarta.validation.constraints.NotEmpty;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.util.Map;

@Validated
@ConfigurationProperties(prefix = "app.kafka")
public record KafkaTopicsProperties(@NotEmpty Map<String, String> topics) {

    public String getTopicName(String alias) {
        String name = topics.get(alias);
        if (name == null) {
            throw new IllegalStateException("No Kafka topic configured for alias: " + alias);
        }
        return name;
    }
}