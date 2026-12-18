package com.example.analyticsservice.model;

import java.time.Instant;

/** Ventas de un producto en una ventana de 1 minuto. Se publica en "product-sales-1m". */
public record ProductSales(String productId, Instant windowStart, Instant windowEnd, long orders, long units) {
}
