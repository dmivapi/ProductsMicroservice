package com.epam.learn.kafka.productsmicroservice.service;

import com.epam.learn.kafka.productsmicroservice.dto.CreateProductRequest;

public interface ProductService {

    String createProduct(CreateProductRequest product);
}
