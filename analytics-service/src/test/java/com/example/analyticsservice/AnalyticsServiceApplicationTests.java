package com.example.analyticsservice;

import org.apache.kafka.common.serialization.StringSerializer;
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
import java.time.Instant;
import java.util.UUID;

import static org.awaitility.Awaitility.await;

/**
 * La aplicación completa contra un broker embebido: Kafka Streams arrancado por Spring,
 * y las consultas interactivas respondiendo por HTTP.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "spring.kafka.streams.properties.processing.guarantee=at_least_once",
        "spring.kafka.streams.state-dir=${java.io.tmpdir}/kafka-streams-test-${random.uuid}"})
@EmbeddedKafka(partitions = 3, topics = {"orders", "inventory-changes"})
class AnalyticsServiceApplicationTests {

    @LocalServerPort int port;
    @Autowired EmbeddedKafkaBroker broker;

    @Test
    void lasUnidadesVendidasSePuedenConsultarPorHttp() {
        var producer = new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(
                KafkaTestUtils.producerProps(broker), new StringSerializer(), new StringSerializer()));
        for (int i = 0; i < 3; i++) {
            producer.send("orders", "sku-it", """
                    {"id":"%s","productId":"sku-it","quantity":2,"createdAt":"%s"}"""
                    .formatted(UUID.randomUUID(), Instant.now())).join();
        }

        WebTestClient client = WebTestClient.bindToServer()
                .baseUrl("http://localhost:" + port)
                .responseTimeout(Duration.ofSeconds(30))
                .build();

        await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofSeconds(1)).untilAsserted(() ->
                client.get().uri("/api/analytics/units-sold/sku-it").exchange()
                        .expectStatus().isOk()
                        .expectBody().jsonPath("$.units").isEqualTo(6));

        client.get().uri("/api/analytics/topology").exchange()
                .expectStatus().isOk()
                .expectBody(String.class).value(t -> org.assertj.core.api.Assertions.assertThat(t)
                        .contains("units-sold-store", "orders-join-inventory"));
    }
}
