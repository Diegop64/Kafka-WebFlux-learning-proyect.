package com.example.inventoryservice.kafka;

import com.example.inventoryservice.config.KafkaConfig;
import com.example.inventoryservice.model.DeadLetter;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;

/**
 * Lee la DLT ("buzón de cartas devueltas") para que puedas ver qué falló y por qué.
 * En producción, aquí habría alertas y una herramienta para reprocesar los mensajes.
 *
 * <p>Lee el valor como texto (sobrescribe el deserializador con {@code properties}): en la DLT
 * conviven mensajes que eran JSON válido y otros que ni siquiera lo eran.
 */
@Slf4j
@Component
public class DeadLetterListener {

    private final Deque<DeadLetter> recent = new ArrayDeque<>();

    @KafkaListener(topics = KafkaConfig.ORDERS_DLT_TOPIC, groupId = "inventory-dlt-inspector",
            properties = "value.deserializer=org.apache.kafka.common.serialization.StringDeserializer")
    public void onDeadLetter(@Payload(required = false) String value,
                             @Header(name = KafkaHeaders.DLT_EXCEPTION_FQCN, required = false) byte[] exceptionClass,
                             @Header(name = KafkaHeaders.DLT_EXCEPTION_CAUSE_FQCN, required = false) byte[] causeClass,
                             @Header(name = KafkaHeaders.DLT_EXCEPTION_MESSAGE, required = false) byte[] exceptionMessage,
                             @Header(name = KafkaHeaders.DLT_ORIGINAL_PARTITION, required = false) byte[] originalPartition,
                             @Header(name = KafkaHeaders.DLT_ORIGINAL_OFFSET, required = false) byte[] originalOffset) {
        DeadLetter letter = new DeadLetter(value, text(exceptionClass), text(causeClass), text(exceptionMessage),
                integer(originalPartition), longValue(originalOffset), Instant.now());
        log.warn("DLT: {} / causa {} (partición original {}, offset {}): {}",
                letter.exceptionClass(), letter.causeClass(), letter.originalPartition(), letter.originalOffset(), letter.exceptionMessage());
        synchronized (recent) {
            recent.addFirst(letter);
            if (recent.size() > 100) {
                recent.removeLast();
            }
        }
    }

    public List<DeadLetter> recent() {
        synchronized (recent) {
            return List.copyOf(recent);
        }
    }

    private static String text(byte[] bytes) {
        return bytes == null ? null : new String(bytes, StandardCharsets.UTF_8);
    }

    /** Spring Kafka guarda la partición y el offset originales como enteros binarios (4 y 8 bytes). */
    private static Integer integer(byte[] bytes) {
        return bytes == null || bytes.length != 4 ? null : java.nio.ByteBuffer.wrap(bytes).getInt();
    }

    private static Long longValue(byte[] bytes) {
        return bytes == null || bytes.length != 8 ? null : java.nio.ByteBuffer.wrap(bytes).getLong();
    }
}
