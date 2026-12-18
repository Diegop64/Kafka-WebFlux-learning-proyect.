package com.example.labs.common;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Los eventos de los laboratorios: una tienda con clientes, productos, pedidos y pagos.
 *
 * <ul>
 *   <li>lab-orders: clave = customerId (los pedidos de un cliente, en orden).</li>
 *   <li>lab-products: clave = productId, topic compactado (catálogo actual).</li>
 *   <li>lab-payments: clave = orderId.</li>
 * </ul>
 * Que cada topic use una clave distinta es a propósito: en los joins de Kafka Streams habrá que
 * cambiar la clave (y verás la repartición que eso provoca).
 */
public final class Events {

    public static final String ORDERS = "lab-orders";
    public static final String PRODUCTS = "lab-products";
    public static final String PAYMENTS = "lab-payments";

    public static final List<Product> CATALOG = List.of(
            new Product("p-1", "Teclado mecánico", "periféricos", 89.0),
            new Product("p-2", "Ratón inalámbrico", "periféricos", 25.0),
            new Product("p-3", "Monitor 27\"", "pantallas", 249.0),
            new Product("p-4", "Portátil 14\"", "ordenadores", 1099.0),
            new Product("p-5", "Cable USB-C", "accesorios", 9.5));

    public static final List<String> CUSTOMERS = List.of("c-ana", "c-luis", "c-marta", "c-pablo", "c-sara");

    private Events() {
    }

    public record Order(String id, String customerId, String productId, int quantity, double unitPrice, Instant createdAt) {
        public double total() {
            return quantity * unitPrice;
        }
    }

    public record Product(String id, String name, String category, double price) {
    }

    public record Payment(String orderId, double amount, Instant paidAt) {
    }

    public static Order randomOrder() {
        ThreadLocalRandom r = ThreadLocalRandom.current();
        Product product = CATALOG.get(r.nextInt(CATALOG.size()));
        return new Order(UUID.randomUUID().toString(), CUSTOMERS.get(r.nextInt(CUSTOMERS.size())),
                product.id(), 1 + r.nextInt(3), product.price(), Instant.now());
    }
}
