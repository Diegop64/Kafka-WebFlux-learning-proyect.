package com.example.analyticsservice.model;

import java.time.Instant;

/** Alerta de stock bajo. Se publica en "low-stock-alerts". */
public record LowStockAlert(String productId, int stock, int threshold, Instant detectedAt) {
}
