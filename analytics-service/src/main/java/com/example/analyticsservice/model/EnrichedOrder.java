package com.example.analyticsservice.model;

/**
 * Pedido enriquecido con el stock que había en ese momento (join KStream-KTable).
 * stockAtOrderTime es null si todavía no se conocía el stock del producto (left join).
 */
public record EnrichedOrder(String orderId, String productId, int quantity, Integer stockAtOrderTime) {
}
