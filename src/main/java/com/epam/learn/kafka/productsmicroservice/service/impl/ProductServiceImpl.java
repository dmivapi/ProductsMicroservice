package com.epam.learn.kafka.productsmicroservice.service.impl;

import com.epam.learn.kafka.productsmicroservice.config.KafkaTopicsProperties;
import com.epam.learn.kafka.productsmicroservice.mapper.ProductMapper;
import com.epam.learn.kafka.productsmicroservice.dto.CreateProductRequest;
import com.epam.learn.kafka.core.ProductCreatedEvent;
import com.epam.learn.kafka.productsmicroservice.service.ProductService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class ProductServiceImpl implements ProductService {

    private final ProductMapper productMapper;
    private final KafkaTopicsProperties kafkaTopicsProperties;
    private final KafkaTemplate<String, ProductCreatedEvent> kafkaTemplate;

    @Override
    public String createProduct(CreateProductRequest product) throws Exception {
        String productId = UUID.randomUUID().toString();
        String topicName = kafkaTopicsProperties.getTopicName("product-created");
        ProductCreatedEvent productCreatedEvent = productMapper.toProductCreatedEvent(productId, product);

        log.info("Before publishing a ProductCreatedEvent");

        ProducerRecord<String, ProductCreatedEvent> producerRecord = new ProducerRecord<>(topicName, productId, productCreatedEvent);
        producerRecord.headers().add("messageId", UUID.randomUUID().toString().getBytes());

        SendResult<String, ProductCreatedEvent> result = kafkaTemplate.send(producerRecord).get();
        log.info("Partition: {}", result.getRecordMetadata().partition());
        log.info("Topic: {}", result.getRecordMetadata().topic());
        log.info("Offset: {}", result.getRecordMetadata().offset());

        log.info("***** Returning product id");
        return productId;
    }
}
