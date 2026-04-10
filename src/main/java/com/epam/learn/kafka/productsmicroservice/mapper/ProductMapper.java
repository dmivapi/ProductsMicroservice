package com.epam.learn.kafka.productsmicroservice.mapper;

import com.epam.learn.kafka.productsmicroservice.dto.CreateProductRequest;
import com.epam.learn.kafka.productsmicroservice.event.ProductCreatedEvent;
import org.mapstruct.Mapper;

@Mapper(componentModel = "spring")
public interface ProductMapper {

    ProductCreatedEvent toProductCreatedEvent(String productId, CreateProductRequest createProductRequest);
}
