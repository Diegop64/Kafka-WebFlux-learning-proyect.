package com.example.inventoryservice.model;

import java.time.Instant;

public record InventoryItem(
        String productId,
        int stock,
        Instant updatedAt
) {
}
