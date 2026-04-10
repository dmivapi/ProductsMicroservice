package com.epam.learn.kafka.productsmicroservice.service.impl;

import com.epam.learn.kafka.productsmicroservice.config.KafkaTopicsProperties;
import com.epam.learn.kafka.productsmicroservice.mapper.ProductMapper;
import com.epam.learn.kafka.productsmicroservice.dto.CreateProductRequest;
import com.epam.learn.kafka.productsmicroservice.event.ProductCreatedEvent;
import com.epam.learn.kafka.productsmicroservice.service.ProductService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;

@Service
@RequiredArgsConstructor
@Slf4j
public class ProductServiceImpl implements ProductService {

    private final ProductMapper productMapper;
    private final KafkaTopicsProperties kafkaTopicsProperties;
    private final KafkaTemplate<String, ProductCreatedEvent> kafkaTemplate;

    @Override
    public String createProduct(CreateProductRequest product) {
        String productId = UUID.randomUUID().toString();
        String topicName = kafkaTopicsProperties.getTopicName("product-created");
        ProductCreatedEvent productCreatedEvent = productMapper.toProductCreatedEvent(productId, product);

        CompletableFuture<SendResult<String, ProductCreatedEvent>> future = kafkaTemplate.send(topicName, productId, productCreatedEvent);

        future.whenComplete((result, exception) -> {
            if (exception != null) {
                log.error("***** Failed to send ProductCreatedEvent [productId={}] to topic [{}]",
                        productId, topicName, exception);
            } else {
                log.info("***** ProductCreatedEvent sent [productId={}, topic={}, partition={}, offset={}]",
                        productId, topicName,
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            }
        });

        log.info("***** Returning product id");
        return productId;
    }
}
