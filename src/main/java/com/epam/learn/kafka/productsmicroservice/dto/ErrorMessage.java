package com.epam.learn.kafka.productsmicroservice.dto;

import java.time.LocalDateTime;

public record ErrorMessage (LocalDateTime timestamp, String message, String details) {}
