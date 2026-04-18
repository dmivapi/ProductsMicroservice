package com.epam.learn.kafka.productsmicroservice.service.impl;

import com.epam.learn.kafka.core.ProductCreatedEvent;
import com.epam.learn.kafka.productsmicroservice.dto.CreateProductRequest;
import com.epam.learn.kafka.productsmicroservice.service.ProductService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.kafka.listener.MessageListener;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.math.BigDecimal;
import java.util.UUID;
import java.util.concurrent.*;

import static org.assertj.core.api.Assertions.assertThat;

@DirtiesContext
@SpringBootTest
@ActiveProfiles("test")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@EmbeddedKafka(partitions = 3, count = 3, controlledShutdown = true)
class ProductServiceImplIntegrationTest {

    private static final String PRODUCT_TOPIC_NAME = "product-created-events-topic-" + UUID.randomUUID();

    @DynamicPropertySource
    static void overrideEmbeddedKafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("app.kafka.topics.product-created", () -> PRODUCT_TOPIC_NAME);
    }

    @Autowired
    private ProductService productService;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;

    @Autowired
    private ConsumerFactory<String, ProductCreatedEvent> consumerFactory;
    private KafkaMessageListenerContainer<String, ProductCreatedEvent> container;
    private BlockingQueue<ConsumerRecord<String, ProductCreatedEvent>> records = new LinkedBlockingQueue<>();

    @BeforeAll
    void setUp() {
        ContainerProperties containerProperties = new ContainerProperties(PRODUCT_TOPIC_NAME);

        container = new KafkaMessageListenerContainer<>(consumerFactory, containerProperties);
        container.setupMessageListener((MessageListener<String, ProductCreatedEvent>) records::add);
        container.start();
        ContainerTestUtils.waitForAssignment(container, embeddedKafkaBroker.getPartitionsPerTopic());
    }

    @BeforeEach
    void cleanUp() {
        records.clear();
    }


    @Test
    void createProduct_whenGivenValidProductDetails_successfullySendsKafkaMessage() throws Exception {
        // Arrange
        CreateProductRequest createProductRequest = new CreateProductRequest(
                "IPhone 20",
                BigDecimal.valueOf(500),
                100);

        // Act
        productService.createProduct(createProductRequest);

        // Assert
        ConsumerRecord<String, ProductCreatedEvent> actualResult = records.poll(3, TimeUnit.SECONDS);
        assertThat(actualResult).isNotNull();
        assertThat(actualResult.key()).isNotNull();
        ProductCreatedEvent productCreatedEvent = actualResult.value();
        assertThat(productCreatedEvent).usingRecursiveComparison().ignoringFields("productId").isEqualTo(createProductRequest);
    }

    @AfterAll
    void tearDown() {
        container.stop();
    }
}
