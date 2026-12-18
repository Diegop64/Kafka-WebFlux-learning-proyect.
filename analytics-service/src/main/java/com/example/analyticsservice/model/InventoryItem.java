package com.example.analyticsservice.model;

import java.time.Instant;

/** Estado del stock que publica inventory-service en el topic compactado "inventory-changes". */
public record InventoryItem(String productId, int stock, Instant updatedAt) {
}
