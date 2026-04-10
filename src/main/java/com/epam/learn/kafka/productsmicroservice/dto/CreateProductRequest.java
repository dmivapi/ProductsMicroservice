package com.epam.learn.kafka.productsmicroservice.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

import java.math.BigDecimal;

public record CreateProductRequest(@NotBlank String title, @NotNull @Positive BigDecimal price, @NotNull @Positive Integer quantity) {}
