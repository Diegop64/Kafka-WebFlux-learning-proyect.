package com.example.labs.streams;

import com.example.labs.common.Events;
import com.example.labs.common.Json;
import org.apache.kafka.common.serialization.DoubleDeserializer;
import org.apache.kafka.common.serialization.LongDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Las cuatro topologías de los laboratorios, probadas sin broker con TopologyTestDriver.
 * Lee cada test como un ejemplo ejecutable de lo que hace cada operador.
 */
class TopologiesTest {

    static final Instant T0 = Instant.parse("2026-11-23T10:00:00Z");

    TopologyTestDriver driver;

    @AfterEach
    void close() {
        if (driver != null) {
            driver.close();
        }
    }

    private TopologyTestDriver start(Topology topology) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "labs-test");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:1234");
        driver = new TopologyTestDriver(topology, props, T0);
        return driver;
    }

    private TestInputTopic<String, String> orders() {
        return driver.createInputTopic(Events.ORDERS, new StringSerializer(), new StringSerializer());
    }

    private static Events.Order order(String id, String customer, String product, int qty, double price, Instant at) {
        return new Events.Order(id, customer, product, qty, price, at);
    }

    private static void pipe(TestInputTopic<String, String> in, Events.Order o) {
        in.pipeInput(o.customerId(), Json.write(o), o.createdAt());
    }

    @Test
    void stateless_separaPedidosGrandesYNormalesYDescartaBasura() {
        start(StatelessTopology.build());
        var in = orders();
        pipe(in, order("o1", "c-ana", "p-4", 1, 1099, T0));
        pipe(in, order("o2", "c-ana", "p-5", 2, 9.5, T0));
        in.pipeInput("c-x", "esto no es json", T0);
        pipe(in, order("o3", "c-ana", "p-5", 0, 9.5, T0));   // cantidad 0: se filtra

        var big = driver.createOutputTopic(StatelessTopology.BIG, new StringDeserializer(),
                Json.serde(StreamsModels.OrderLine.class).deserializer());
        var normal = driver.createOutputTopic(StatelessTopology.NORMAL, new StringDeserializer(),
                Json.serde(StreamsModels.OrderLine.class).deserializer());
        assertThat(big.readValuesToList()).extracting(StreamsModels.OrderLine::orderId).containsExactly("o1");
        assertThat(normal.readValuesToList()).extracting(StreamsModels.OrderLine::orderId).containsExactly("o2");
    }

    @Test
    void stateful_cuentaPorClienteYSumaPorProductoConReparticion() {
        Topology topology = StatefulTopology.build();
        assertThat(topology.describe().toString()).contains("by-product-repartition");
        start(topology);
        var in = orders();
        pipe(in, order("o1", "c-ana", "p-1", 1, 89, T0));
        pipe(in, order("o2", "c-ana", "p-2", 2, 25, T0));
        pipe(in, order("o3", "c-luis", "p-1", 1, 89, T0));

        var perCustomer = driver.createOutputTopic(StatefulTopology.PER_CUSTOMER, new StringDeserializer(), new LongDeserializer());
        assertThat(perCustomer.readKeyValuesToMap()).containsEntry("c-ana", 2L).containsEntry("c-luis", 1L);

        var revenue = driver.createOutputTopic(StatefulTopology.REVENUE, new StringDeserializer(), new DoubleDeserializer());
        assertThat(revenue.readKeyValuesToMap()).containsEntry("p-1", 178.0).containsEntry("p-2", 50.0);

        assertThat(driver.<String, Long>getKeyValueStore(StatefulTopology.PER_CUSTOMER_STORE).get("c-ana")).isEqualTo(2L);
    }

    @Test
    void windows_suppressSoloEmiteElResultadoFinalAlCerrarLaVentana() {
        start(WindowedTopology.build());
        var in = orders();
        var finals = driver.createOutputTopic(WindowedTopology.REVENUE_FINAL, new StringDeserializer(),
                Json.serde(StreamsModels.WindowResult.class).deserializer());

        pipe(in, order("o1", "c-ana", "p-1", 1, 89, T0.plusSeconds(10)));
        pipe(in, order("o2", "c-luis", "p-1", 1, 89, T0.plusSeconds(40)));
        assertThat(finals.isEmpty()).isTrue();                  // la ventana 10:00-10:01 sigue abierta

        pipe(in, order("o3", "c-sara", "p-2", 1, 25, T0.plusSeconds(95)));   // tiempo > fin + gracia (90 s)
        List<StreamsModels.WindowResult> out = finals.readValuesToList();
        assertThat(out).singleElement().satisfies(r -> {
            assertThat(r.key()).isEqualTo("p-1");
            assertThat(r.windowStart()).isEqualTo(T0);
            assertThat(r.value()).isEqualTo(178.0);
        });
    }

    @Test
    void windows_hoppingMeteCadaPedidoEnCincoVentanas() {
        start(WindowedTopology.build());
        pipe(orders(), order("o1", "c-ana", "p-1", 1, 89, T0.plusSeconds(330)));
        var hopping = driver.createOutputTopic(WindowedTopology.HOPPING, new StringDeserializer(),
                Json.serde(StreamsModels.WindowResult.class).deserializer());
        assertThat(hopping.readValuesToList()).hasSize(5);
    }

    @Test
    void windows_sessionAgrupaPedidosCercanosYSeparaLosLejanos() {
        start(WindowedTopology.build());
        var in = orders();
        pipe(in, order("o1", "c-ana", "p-1", 1, 89, T0));
        pipe(in, order("o2", "c-ana", "p-2", 1, 25, T0.plusSeconds(60)));    // < 2 min: misma sesión
        pipe(in, order("o3", "c-ana", "p-3", 1, 249, T0.plusSeconds(600)));  // > 2 min: sesión nueva

        var sessions = driver.createOutputTopic(WindowedTopology.SESSIONS, new StringDeserializer(),
                Json.serde(StreamsModels.WindowResult.class).deserializer());
        assertThat(sessions.readValuesToList()).extracting(StreamsModels.WindowResult::value)
                .containsExactly(1.0, 2.0, 1.0);
    }

    @Test
    void joins_enriqueceConElCatalogoYEmparejaPedidosConSuPago() {
        start(JoinsTopology.build());
        var products = driver.createInputTopic(Events.PRODUCTS, new StringSerializer(),
                Json.serde(Events.Product.class).serializer());
        var payments = driver.createInputTopic(Events.PAYMENTS, new StringSerializer(),
                Json.serde(Events.Payment.class).serializer());
        products.pipeInput("p-1", Events.CATALOG.getFirst(), T0);

        var in = orders();
        pipe(in, order("o1", "c-ana", "p-1", 2, 89, T0.plusSeconds(1)));
        pipe(in, order("o2", "c-luis", "p-desconocido", 1, 10, T0.plusSeconds(2)));
        payments.pipeInput("o1", new Events.Payment("o1", 178, T0.plusSeconds(4)), T0.plusSeconds(4));
        payments.pipeInput("o2", new Events.Payment("o2", 10, T0.plusSeconds(900)), T0.plusSeconds(900));

        var enriched = driver.createOutputTopic(JoinsTopology.ENRICHED, new StringDeserializer(),
                Json.serde(StreamsModels.EnrichedOrder.class).deserializer());
        assertThat(enriched.readValuesToList()).singleElement()
                .satisfies(e -> assertThat(e.productName()).isEqualTo("Teclado mecánico"));

        var paid = driver.createOutputTopic(JoinsTopology.PAID, new StringDeserializer(),
                Json.serde(StreamsModels.PaidOrder.class).deserializer());
        assertThat(paid.readValuesToList()).extracting(StreamsModels.PaidOrder::orderId).containsExactly("o1");
    }
}
