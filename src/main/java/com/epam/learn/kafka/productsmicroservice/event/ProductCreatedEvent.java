package com.epam.learn.kafka.productsmicroservice.event;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

import java.math.BigDecimal;

public record ProductCreatedEvent(String productId, String title, BigDecimal price, Integer quantity) {}
