package com.example.inventoryservice.service;

import com.example.inventoryservice.exception.InvalidOrderException;
import com.example.inventoryservice.exception.TransientStockException;
import com.example.inventoryservice.model.InventoryItem;
import com.example.inventoryservice.model.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

import java.time.Instant;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Inventario en memoria. Lo llaman 3 hilos consumidores a la vez (uno por partición),
 * así que todo lo compartido es seguro entre hilos.
 */
@Slf4j
@Service
public class InventoryService {

    public static final int INITIAL_STOCK = 100;

    private final ConcurrentHashMap<String, InventoryItem> stock = new ConcurrentHashMap<>();

    /**
     * Consumidor idempotente: recuerda los últimos 10.000 ids de pedido procesados.
     * Si llega un duplicado (reintento del productor, reprocesado tras un fallo), se ignora.
     * En producción esto sería una restricción única en base de datos, no memoria.
     */
    private final Set<String> processedOrderIds = Collections.newSetFromMap(Collections.synchronizedMap(
            new LinkedHashMap<>(16, 0.75f, false) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<String, Boolean> eldest) {
                    return size() > 10_000;
                }
            }));

    /** Contador para simular un fallo temporal en el producto "sku-flaky". */
    private final AtomicInteger flakyAttempts = new AtomicInteger();

    /**
     * Sink multicast: cada actualización se reparte a todos los clientes SSE conectados.
     * directBestEffort: si un cliente va lento, se le descartan actualizaciones en vez de frenar a los demás.
     * Lo llaman varios hilos consumidores, así que emitimos con un pequeño reintento si dos chocan
     * (FAIL_NON_SERIALIZED): la especificación exige que las señales lleguen de una en una.
     */
    private final Sinks.Many<InventoryItem> updates = Sinks.many().multicast().directBestEffort();

    /**
     * Aplica un pedido. Devuelve el nuevo estado del producto, o vacío si el pedido ya se había procesado.
     */
    public Optional<InventoryItem> apply(OrderEvent order) {
        if (order.quantity() <= 0) {
            throw new InvalidOrderException("Cantidad no válida (" + order.quantity() + ") en el pedido " + order.id());
        }
        if ("sku-flaky".equals(order.productId()) && flakyAttempts.incrementAndGet() % 3 != 0) {
            throw new TransientStockException("Fallo temporal simulado (intento " + flakyAttempts.get() + ")");
        }
        if (!processedOrderIds.add(order.id())) {
            log.warn("Pedido {} duplicado: ya estaba procesado, se ignora", order.id());
            return Optional.empty();
        }
        InventoryItem updated = stock.compute(order.productId(), (id, current) -> {
            int currentStock = current == null ? INITIAL_STOCK : current.stock();
            return new InventoryItem(id, currentStock - order.quantity(), Instant.now());
        });
        updates.emitNext(updated, Sinks.EmitFailureHandler.busyLooping(java.time.Duration.ofMillis(50)));
        return Optional.of(updated);
    }

    public Collection<InventoryItem> snapshot() {
        return stock.values();
    }

    public Optional<InventoryItem> find(String productId) {
        return Optional.ofNullable(stock.get(productId));
    }

    public Flux<InventoryItem> liveUpdates() {
        return updates.asFlux();
    }
}
