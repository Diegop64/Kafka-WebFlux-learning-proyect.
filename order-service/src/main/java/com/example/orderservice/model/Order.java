package com.example.orderservice.model;

import java.time.Instant;
import java.util.UUID;

public record Order(
        String id,
        String productId,
        int quantity,
        Instant createdAt
) {
    public static Order of(String productId, int quantity) {
        return new Order(UUID.randomUUID().toString(), productId, quantity, Instant.now());
    }
}
