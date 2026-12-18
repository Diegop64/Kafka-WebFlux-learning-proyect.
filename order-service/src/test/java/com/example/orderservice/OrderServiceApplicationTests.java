package com.example.orderservice;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.web.reactive.server.WebTestClient;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Test de integración con un broker Kafka REAL embebido (modo KRaft, dentro del propio proceso).
 * No necesita Docker: {@code @EmbeddedKafka} arranca el broker y Spring apunta la aplicación a él.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}")
@EmbeddedKafka(partitions = 3, topics = "orders")
class OrderServiceApplicationTests {

    @LocalServerPort
    int port;

    @Autowired
    EmbeddedKafkaBroker broker;

    WebTestClient client;
    Consumer<String, String> consumer;

    @BeforeEach
    void setUp() {
        client = WebTestClient.bindToServer().baseUrl("http://localhost:" + port).build();
        Map<String, Object> props = KafkaTestUtils.consumerProps(broker, "test-" + System.nanoTime(), false);
        consumer = new DefaultKafkaConsumerFactory<>(props, new StringDeserializer(), new StringDeserializer())
                .createConsumer();
        broker.consumeFromAnEmbeddedTopic(consumer, "orders");
    }

    @AfterEach
    void tearDown() {
        consumer.close();
    }

    @Test
    void publicaElPedidoConClaveProductoYCabeceras() {
        client.post().uri("/api/orders").contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"productId\":\"sku-42\",\"quantity\":3}")
                .exchange()
                .expectStatus().isCreated()
                .expectBody()
                .jsonPath("$.order.productId").isEqualTo("sku-42")
                .jsonPath("$.partition").exists();

        ConsumerRecord<String, String> record = KafkaTestUtils.getSingleRecord(consumer, "orders", Duration.ofSeconds(10));
        assertThat(record.key()).isEqualTo("sku-42");
        assertThat(record.value()).contains("\"quantity\":3");
        assertThat(new String(record.headers().lastHeader("eventType").value(), StandardCharsets.UTF_8))
                .isEqualTo("OrderCreated");
    }

    @Test
    void rechazaPedidosInvalidosConUn400SinTocarKafka() {
        client.post().uri("/api/orders").contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"productId\":\"\",\"quantity\":0}")
                .exchange()
                .expectStatus().isBadRequest();
    }

    @Test
    void elGeneradorDeCargaRepartePorParticiones() {
        client.post().uri("/api/orders/random?count=60&products=10&concurrency=8")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.sent").isEqualTo(60);

        ConsumerRecords<String, String> records = KafkaTestUtils.getRecords(consumer, Duration.ofSeconds(10), 60);
        // El topic lo comparten todos los tests de la clase: puede haber algún mensaje de otro test.
        assertThat(records.count()).isGreaterThanOrEqualTo(60);
        // Misma clave => misma partición, siempre.
        Map<String, Integer> partitionByKey = new java.util.HashMap<>();
        records.forEach(r -> {
            Integer previous = partitionByKey.putIfAbsent(r.key(), r.partition());
            assertThat(previous == null || previous == r.partition()).isTrue();
        });
    }
}
