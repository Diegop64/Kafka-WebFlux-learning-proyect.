package com.example.orderservice.kafka;

import com.example.orderservice.model.Order;
import com.example.orderservice.model.OrderAccepted;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.time.Duration;

/**
 * Publica pedidos en Kafka desde código reactivo.
 *
 * <p>Conceptos que enseña esta clase:
 * <ul>
 *   <li><b>Clave = productId</b>: todos los pedidos de un mismo producto van a la misma partición,
 *       así que se procesan en orden entre sí (el orden en Kafka solo existe dentro de una partición).</li>
 *   <li><b>Cabeceras</b>: metadatos del evento (tipo, origen) que viajan aparte del cuerpo.</li>
 *   <li><b>Mono.fromFuture(Supplier)</b>: la versión con Supplier es perezosa; el envío solo ocurre
 *       cuando alguien se suscribe. Con {@code Mono.fromFuture(future)} el envío ya habría empezado.</li>
 *   <li><b>timeout</b>: toda llamada externa necesita un límite de tiempo.</li>
 * </ul>
 */
@Slf4j
@Component
public class OrderPublisher {

    public static final String TOPIC = "orders";

    private final KafkaTemplate<String, Order> kafkaTemplate;
    /** Plantilla aparte que envía texto tal cual: solo sirve para provocar mensajes "venenosos". */
    private final KafkaTemplate<String, String> rawTemplate;

    public OrderPublisher(KafkaTemplate<String, Order> kafkaTemplate, ProducerFactory<String, Order> producerFactory) {
        this.kafkaTemplate = kafkaTemplate;
        // Reutilizamos la misma configuración del productor, pero con serializadores de texto.
        this.rawTemplate = new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(
                producerFactory.getConfigurationProperties(), new StringSerializer(), new StringSerializer()));
    }

    public Mono<OrderAccepted> publish(Order order) {
        ProducerRecord<String, Order> record = new ProducerRecord<>(TOPIC, order.productId(), order);
        record.headers().add("eventType", "OrderCreated".getBytes(StandardCharsets.UTF_8));
        record.headers().add("source", "order-service".getBytes(StandardCharsets.UTF_8));

        return Mono.fromFuture(() -> kafkaTemplate.send(record))
                .timeout(Duration.ofSeconds(5))
                .map(result -> new OrderAccepted(order,
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset()))
                .doOnNext(accepted -> log.debug("Pedido {} (producto {}) -> partición {} offset {}",
                        order.id(), order.productId(), accepted.partition(), accepted.offset()))
                .doOnError(e -> log.error("No se pudo publicar el pedido {}: {}", order.id(), e.toString()));
    }

    /** Envía un texto que NO es JSON válido. El consumidor no podrá deserializarlo: acabará en la DLT. */
    public Mono<Void> publishRaw(String key, String payload) {
        return Mono.fromFuture(() -> rawTemplate.send(TOPIC, key, payload))
                .timeout(Duration.ofSeconds(5))
                .then();
    }
}
