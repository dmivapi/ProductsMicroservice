package com.epam.learn.kafka.productsmicroservice.service;

import com.epam.learn.kafka.productsmicroservice.dto.CreateProductRequest;

import java.util.concurrent.ExecutionException;

public interface ProductService {

    String createProduct(CreateProductRequest product) throws Exception;
}
