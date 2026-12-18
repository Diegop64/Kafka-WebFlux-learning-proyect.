package com.example.dashboard;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.web.reactive.server.WebTestClient;

import java.time.Duration;

/**
 * El panel con un broker embebido y los tres servicios APAGADOS (puertos sin nadie escuchando):
 * la parte de Kafka debe funcionar y el gateway debe responder 503 con un mensaje claro, no colgarse.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "dashboard.order-url=http://localhost:1",
        "dashboard.inventory-url=http://localhost:1",
        "dashboard.analytics-url=http://localhost:1"})
@EmbeddedKafka(partitions = 3, topics = "orders")
class DashboardApplicationTests {

    @LocalServerPort
    int port;

    @Autowired
    EmbeddedKafkaBroker broker;

    WebTestClient client;

    @BeforeEach
    void setUp() {
        client = WebTestClient.bindToServer().baseUrl("http://localhost:" + port)
                .responseTimeout(Duration.ofSeconds(20)).build();
    }

    @Test
    void sirveLaInterfaz() {
        client.get().uri("/").exchange().expectStatus().isOk()
                .expectBody(String.class).value(html -> org.assertj.core.api.Assertions.assertThat(html).contains("app.js"));
    }

    @Test
    void listaTopicsYLeeLosUltimosMensajes() throws Exception {
        var template = new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(
                KafkaTestUtils.producerProps(broker), new StringSerializer(), new StringSerializer()));
        for (int i = 0; i < 5; i++) {
            template.send(new ProducerRecord<>("orders", "sku-" + i, "{\"n\":" + i + "}")).get();
        }

        client.get().uri("/api/kafka/topics").exchange().expectStatus().isOk()
                .expectBody()
                .jsonPath("$[?(@.name=='orders')].partitions").isEqualTo(3)
                .jsonPath("$[?(@.name=='orders')].messages").isEqualTo(5);

        client.get().uri("/api/kafka/topics/orders/messages?limit=3").exchange().expectStatus().isOk()
                .expectBody().jsonPath("$.length()").isEqualTo(3);
    }

    @Test
    void elGatewayDevuelve503SiElServicioNoEstaArrancado() {
        client.get().uri("/gw/inventory").exchange().expectStatus().isEqualTo(503)
                .expectBody().jsonPath("$.service").isEqualTo("inventory-service");
    }

    @Test
    void laSaludMarcaKafkaArribaYLosServiciosAbajo() {
        client.get().uri("/gw/health").exchange().expectStatus().isOk()
                .expectBody()
                .jsonPath("$.kafka.up").isEqualTo(true)
                .jsonPath("$['order-service'].up").isEqualTo(false);
    }
}
