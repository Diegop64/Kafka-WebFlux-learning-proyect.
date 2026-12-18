package com.example.inventoryservice.kafka;

import com.example.inventoryservice.config.KafkaConfig;
import com.example.inventoryservice.model.OrderEvent;
import com.example.inventoryservice.service.InventoryService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;

/**
 * Consume los pedidos y actualiza el inventario.
 *
 * <p>Este método se ejecuta en un hilo consumidor de Spring Kafka, NO en un event loop:
 * aquí sí está permitido bloquear (por ejemplo, esperar la confirmación del envío).
 * Si lanza una excepción, el offset no se confirma y entra en juego el DefaultErrorHandler
 * (reintentos y, si se agotan, DLT). Ver config/KafkaConfig.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OrderEventListener {

    private final InventoryService inventoryService;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    @KafkaListener(topics = KafkaConfig.ORDERS_TOPIC, groupId = "inventory-service")
    public void onOrder(@Payload OrderEvent event,
                        @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                        @Header(KafkaHeaders.OFFSET) long offset,
                        @Header(name = "eventType", required = false) byte[] eventType) throws Exception {
        String type = eventType == null ? "?" : new String(eventType, StandardCharsets.UTF_8);
        log.info("[{}] partición {} offset {} -> {} pedido {} ({} x {})",
                Thread.currentThread().getName(), partition, offset, type,
                event.id(), event.quantity(), event.productId());

        var updated = inventoryService.apply(event);
        if (updated.isPresent()) {
            // Publicamos el nuevo stock en un topic COMPACTADO, con clave = producto:
            // Kafka conservará al menos el último valor de cada producto (docs/06-compactacion.md).
            // Esperamos la confirmación: si falla, la excepción provoca un reintento del pedido entero.
            kafkaTemplate.send(KafkaConfig.INVENTORY_TOPIC, event.productId(), updated.get())
                    .get(5, TimeUnit.SECONDS);
        }
    }
}
