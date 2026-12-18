package com.example.analyticsservice.model;

import java.time.Instant;

/** Evento que publica order-service en el topic "orders" (clave = productId). */
public record Order(String id, String productId, int quantity, Instant createdAt) {
}
