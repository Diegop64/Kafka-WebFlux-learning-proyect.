package com.example.inventoryservice.config;

import com.example.inventoryservice.exception.InvalidOrderException;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Topics, productor y manejo de errores del consumidor.
 */
@Slf4j
@Configuration
public class KafkaConfig {

    public static final String ORDERS_TOPIC = "orders";
    public static final String ORDERS_DLT_TOPIC = "orders.DLT";
    public static final String INVENTORY_TOPIC = "inventory-changes";

    /** La DLT con las mismas particiones que el topic original: el mensaje fallido va a la misma partición. */
    @Bean
    public NewTopic ordersDltTopic() {
        return TopicBuilder.name(ORDERS_DLT_TOPIC).partitions(3).replicas(1).build();
    }

    /**
     * Topic COMPACTADO: Kafka conserva al menos el último mensaje de cada clave (producto).
     * Funciona como una tabla "stock actual por producto" que cualquiera puede reconstruir leyendo desde el principio.
     * segment.ms y min.cleanable.dirty.ratio bajos para que la compactación se note en local en pocos minutos.
     */
    @Bean
    public NewTopic inventoryChangesTopic() {
        return TopicBuilder.name(INVENTORY_TOPIC).partitions(3).replicas(1)
                .config(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_COMPACT)
                .config(TopicConfig.SEGMENT_MS_CONFIG, "60000")
                .config(TopicConfig.MIN_CLEANABLE_DIRTY_RATIO_CONFIG, "0.01")
                .build();
    }

    /**
     * Una sola plantilla para todo lo que publica este servicio:
     * <ul>
     *   <li>objetos (InventoryItem, OrderEvent reintentado) → JSON;</li>
     *   <li>byte[] → tal cual. Es lo que llega a la DLT cuando el mensaje original ni siquiera era JSON:
     *       Spring reenvía los bytes originales sin tocarlos.</li>
     * </ul>
     * Al declarar nuestro propio KafkaTemplate, Spring Boot ya no crea el suyo.
     */
    @Bean
    public KafkaTemplate<String, Object> kafkaTemplate(ProducerFactory<?, ?> bootProducerFactory) {
        Map<Class<?>, Serializer<?>> byType = new LinkedHashMap<>();
        byType.put(byte[].class, new ByteArraySerializer());
        byType.put(Object.class, new JacksonJsonSerializer<>().noTypeInfo());
        var factory = new DefaultKafkaProducerFactory<String, Object>(
                bootProducerFactory.getConfigurationProperties(),
                new StringSerializer(),
                new DelegatingByTypeSerializer(byType, true));
        return new KafkaTemplate<>(factory);
    }

    /**
     * Manejo de errores del consumidor (docs/07-errores-y-dlt.md):
     * <ol>
     *   <li>Reintenta hasta 3 veces con espera exponencial: 500 ms, 1 s, 2 s.</li>
     *   <li>Si sigue fallando, publica el mensaje en orders.DLT con cabeceras que explican el error,
     *       confirma el offset y sigue con el siguiente. La partición no se queda atascada.</li>
     *   <li>Los errores que nunca se arreglarán reintentando (JSON roto, regla de negocio) van directos a la DLT.</li>
     * </ol>
     * Spring Boot conecta este bean al contenedor de listeners automáticamente.
     */
    @Bean
    public DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, Object> kafkaTemplate) {
        var recoverer = new DeadLetterPublishingRecoverer(kafkaTemplate,
                (record, exception) -> new TopicPartition(record.topic() + ".DLT", record.partition()));

        var backOff = new ExponentialBackOffWithMaxRetries(3);
        backOff.setInitialInterval(500);
        backOff.setMultiplier(2.0);
        backOff.setMaxInterval(5_000);

        var handler = new DefaultErrorHandler(recoverer, backOff);
        handler.addNotRetryableExceptions(InvalidOrderException.class, DeserializationException.class);
        handler.setRetryListeners((record, exception, attempt) ->
                log.warn("Fallo en la entrega {} del offset {} (partición {}): {}", attempt, record.offset(),
                        record.partition(), NestedExceptionUtils.getMostSpecificCause(exception).getMessage()));
        return handler;
    }
}
