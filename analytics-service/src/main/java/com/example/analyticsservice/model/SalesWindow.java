package com.example.analyticsservice.model;

/**
 * Acumulador de una ventana: número de pedidos y unidades. Es inmutable: cada pedido crea uno nuevo.
 * Kafka Streams lo guarda serializado en el state store y en su changelog.
 */
public record SalesWindow(long orders, long units) {

    public static SalesWindow empty() {
        return new SalesWindow(0, 0);
    }

    public SalesWindow add(Order order) {
        return new SalesWindow(orders + 1, units + order.quantity());
    }
}
