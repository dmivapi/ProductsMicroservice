package com.epam.learn.kafka.productsmicroservice.service.impl;

import com.epam.learn.kafka.core.ProductCreatedEvent;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;

@SpringBootTest
@MockitoBean(types = KafkaAdmin.class)
public class ProducerFactoryConfigTest {

    @Autowired
    KafkaTemplate<String, ProductCreatedEvent> kafkaTemplate;

    @Test
    void idempotenceEnabled_hasRequiredProperties() {
        // Arrange
        ProducerFactory<String, ProductCreatedEvent> producerFactory = kafkaTemplate.getProducerFactory();

        // Act
        Map<String, Object> config = producerFactory.getConfigurationProperties();

        // Assert
        assertAll(
                () -> assertThat(config).hasEntrySatisfying(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG,
                        value -> assertThat(value.toString()).isEqualTo(Boolean.TRUE.toString())),
                () -> assertThat(config.getOrDefault(ProducerConfig.ACKS_CONFIG, "all").toString().toLowerCase()).isIn("all", "-1"),
                () -> assertThat(Integer.parseInt(config.getOrDefault(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5).toString())).isLessThanOrEqualTo(5),
                () -> assertThat(Integer.parseInt(config.getOrDefault(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE).toString())).isPositive()
        );
    }
}
