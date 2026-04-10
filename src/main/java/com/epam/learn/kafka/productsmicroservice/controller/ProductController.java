package com.epam.learn.kafka.productsmicroservice.controller;

import com.epam.learn.kafka.productsmicroservice.dto.CreateProductRequest;
import com.epam.learn.kafka.productsmicroservice.service.ProductService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/products")
@RequiredArgsConstructor
public class ProductController {

    private final ProductService productService;

    @PostMapping
    public ResponseEntity<String> createProduct(@Valid @RequestBody CreateProductRequest createProductRequest) {
        String productId = productService.createProduct(createProductRequest);
        return ResponseEntity.status(HttpStatus.CREATED).body(productId);
    }
}
