package com.example.orderservice.model;

/**
 * Respuesta de la API: el pedido y dónde quedó guardado en Kafka.
 * Ver la partición y el offset ayuda a entender el particionado por clave.
 */
public record OrderAccepted(Order order, int partition, long offset) {
}
