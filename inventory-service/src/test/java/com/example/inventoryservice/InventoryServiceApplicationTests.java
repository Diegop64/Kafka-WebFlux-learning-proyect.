package com.example.inventoryservice;

import com.example.inventoryservice.kafka.DeadLetterListener;
import com.example.inventoryservice.model.InventoryItem;
import com.example.inventoryservice.service.InventoryService;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;

import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Flujo completo contra un broker Kafka real embebido: pedido válido, mensaje venenoso,
 * error de negocio, duplicado y fallo temporal con reintentos.
 */
@SpringBootTest(properties = "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}")
@EmbeddedKafka(partitions = 3, topics = {"orders", "orders.DLT", "inventory-changes"})
class InventoryServiceApplicationTests {

    @Autowired EmbeddedKafkaBroker broker;
    @Autowired InventoryService inventory;
    @Autowired DeadLetterListener deadLetters;

    KafkaTemplate<String, String> rawProducer;

    @BeforeEach
    void setUp() {
        rawProducer = new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(
                KafkaTestUtils.producerProps(broker), new StringSerializer(), new StringSerializer()));
    }

    private void send(String productId, String json) {
        rawProducer.send("orders", productId, json).join();
    }

    private static String order(String id, String productId, int quantity) {
        return "{\"id\":\"%s\",\"productId\":\"%s\",\"quantity\":%d,\"createdAt\":\"2026-11-23T10:00:00Z\"}"
                .formatted(id, productId, quantity);
    }

    private int stockOf(String productId) {
        return inventory.find(productId).map(InventoryItem::stock).orElse(-1);
    }

    @Test
    void unPedidoValidoDescuentaStockYPublicaElCambioEnElTopicCompactado() {
        send("sku-a", order(UUID.randomUUID().toString(), "sku-a", 3));

        await().atMost(Duration.ofSeconds(15)).until(() -> stockOf("sku-a") == 97);

        Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<>(
                KafkaTestUtils.consumerProps(broker, "check-" + UUID.randomUUID(), false),
                new StringDeserializer(), new StringDeserializer()).createConsumer();
        broker.consumeFromAnEmbeddedTopic(consumer, "inventory-changes");
        ConsumerRecord<String, String> change = KafkaTestUtils.getSingleRecord(consumer, "inventory-changes", Duration.ofSeconds(10));
        assertThat(change.key()).isEqualTo("sku-a");
        assertThat(change.value()).contains("\"stock\":97");
        consumer.close();
    }

    @Test
    void unMensajeQueNoEsJsonVaDirectoALaDlt() {
        send("sku-poison", "{esto no es JSON");

        await().atMost(Duration.ofSeconds(15)).until(() -> deadLetters.recent().stream()
                .anyMatch(d -> "{esto no es JSON".equals(d.value())));
        assertThat(deadLetters.recent().getFirst().exceptionClass()).contains("DeserializationException");
    }

    @Test
    void unErrorDeNegocioNoSeReintentaYVaALaDlt() {
        send("sku-invalid", order(UUID.randomUUID().toString(), "sku-invalid", -5));

        await().atMost(Duration.ofSeconds(15)).until(() -> deadLetters.recent().stream()
                .anyMatch(d -> d.exceptionMessage() != null && d.exceptionMessage().contains("Cantidad no válida")));
        assertThat(stockOf("sku-invalid")).isEqualTo(-1);
    }

    @Test
    void unPedidoDuplicadoSoloSeAplicaUnaVez() {
        String id = UUID.randomUUID().toString();
        send("sku-dup", order(id, "sku-dup", 1));
        send("sku-dup", order(id, "sku-dup", 1));
        send("sku-dup", order(UUID.randomUUID().toString(), "sku-dup", 1));

        await().atMost(Duration.ofSeconds(15)).until(() -> stockOf("sku-dup") == 98);
        await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(5)).until(() -> stockOf("sku-dup") == 98);
    }

    @Test
    void unFalloTemporalSeReintentaHastaQueFunciona() {
        send("sku-flaky", order(UUID.randomUUID().toString(), "sku-flaky", 1));

        // Falla 2 veces (esperas de 500 ms y 1 s) y a la tercera funciona.
        await().atMost(Duration.ofSeconds(20)).until(() -> stockOf("sku-flaky") == 99);
    }
}
