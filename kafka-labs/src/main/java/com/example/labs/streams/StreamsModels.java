package com.example.labs.streams;

import java.time.Instant;

/** Tipos que producen las topologías de los laboratorios de Kafka Streams. */
public final class StreamsModels {

    private StreamsModels() {
    }

    public record OrderLine(String orderId, String customerId, String productId, double total) {
    }

    /** Resultado de una ventana, con la clave y el intervalo visibles (la clave Windowed no es JSON legible). */
    public record WindowResult(String key, Instant windowStart, Instant windowEnd, double value) {
    }

    public record EnrichedOrder(String orderId, String customerId, String productName, String category, double total) {
    }

    public record PaidOrder(String orderId, String customerId, double total, Instant orderedAt, Instant paidAt) {
    }
}
