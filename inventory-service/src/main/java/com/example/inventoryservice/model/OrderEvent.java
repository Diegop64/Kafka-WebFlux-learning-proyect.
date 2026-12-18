package com.example.inventoryservice.model;

import java.time.Instant;

public record OrderEvent(
        String id,
        String productId,
        int quantity,
        Instant createdAt
) {
}
