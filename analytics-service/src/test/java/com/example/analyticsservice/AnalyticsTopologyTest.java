package com.example.analyticsservice;

import com.example.analyticsservice.model.EnrichedOrder;
import com.example.analyticsservice.model.InventoryItem;
import com.example.analyticsservice.model.LowStockAlert;
import com.example.analyticsservice.model.Order;
import com.example.analyticsservice.model.ProductSales;
import com.example.analyticsservice.streams.AnalyticsTopology;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.state.KeyValueStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Properties;

import static com.example.analyticsservice.streams.AnalyticsTopology.json;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Prueba la topología SIN broker con TopologyTestDriver: en memoria, en milisegundos y controlando el reloj.
 * Es la forma más rápida de aprender Kafka Streams: cambia la topología y mira qué sale.
 */
class AnalyticsTopologyTest {

    static final Instant T0 = Instant.parse("2026-11-23T10:00:00Z");

    TopologyTestDriver driver;
    TestInputTopic<String, Order> orders;
    TestInputTopic<String, InventoryItem> inventory;
    TestOutputTopic<String, ProductSales> sales;
    TestOutputTopic<String, EnrichedOrder> enriched;
    TestOutputTopic<String, LowStockAlert> alerts;

    @BeforeEach
    void setUp() {
        StreamsBuilder builder = new StreamsBuilder();
        AnalyticsTopology.build(builder);
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "analytics-test");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:1234");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        driver = new TopologyTestDriver(builder.build(), props, T0);

        orders = driver.createInputTopic(AnalyticsTopology.ORDERS, new StringSerializer(), json(Order.class).serializer());
        inventory = driver.createInputTopic(AnalyticsTopology.INVENTORY, new StringSerializer(), json(InventoryItem.class).serializer());
        sales = driver.createOutputTopic(AnalyticsTopology.SALES_1M, new StringDeserializer(), json(ProductSales.class).deserializer());
        enriched = driver.createOutputTopic(AnalyticsTopology.ENRICHED, new StringDeserializer(), json(EnrichedOrder.class).deserializer());
        alerts = driver.createOutputTopic(AnalyticsTopology.LOW_STOCK, new StringDeserializer(), json(LowStockAlert.class).deserializer());
    }

    @AfterEach
    void tearDown() {
        driver.close();
    }

    private void order(String id, String product, int qty, Instant at) {
        orders.pipeInput(product, new Order(id, product, qty, at), at);
    }

    @Test
    void sumaUnidadesPorProductoEnUnStoreConsultable() {
        order("o1", "sku-1", 2, T0);
        order("o2", "sku-1", 3, T0.plusSeconds(5));
        order("o3", "sku-2", 1, T0.plusSeconds(6));
        order("o4", "sku-2", -1, T0.plusSeconds(7));   // inválido: se descarta

        KeyValueStore<String, Long> store = driver.getKeyValueStore(AnalyticsTopology.UNITS_STORE);
        assertThat(store.get("sku-1")).isEqualTo(5L);
        assertThat(store.get("sku-2")).isEqualTo(1L);
    }

    @Test
    void agrupaLasVentasEnVentanasDeUnMinuto() {
        order("o1", "sku-1", 2, T0.plusSeconds(10));
        order("o2", "sku-1", 1, T0.plusSeconds(50));
        order("o3", "sku-1", 4, T0.plusSeconds(70));   // ya es la ventana siguiente (10:01-10:02)

        List<KeyValue<String, ProductSales>> out = sales.readKeyValuesToList();
        // Cada actualización de una ventana produce un evento: 3 pedidos -> 3 eventos.
        assertThat(out).hasSize(3);
        ProductSales firstWindowFinal = out.get(1).value;
        assertThat(firstWindowFinal.windowStart()).isEqualTo(T0);
        assertThat(firstWindowFinal.orders()).isEqualTo(2);
        assertThat(firstWindowFinal.units()).isEqualTo(3);
        assertThat(out.get(2).value.windowStart()).isEqualTo(T0.plusSeconds(60));
    }

    @Test
    void unPedidoQueLlegaFueraDelPeriodoDeGraciaSeDescarta() {
        order("o1", "sku-1", 1, T0.plusSeconds(10));
        order("o2", "sku-1", 1, T0.plusSeconds(200));  // el "tiempo del stream" avanza a 10:03:20
        order("o3", "sku-1", 1, T0.plusSeconds(20));   // pertenece a 10:00-10:01, que cerró a 10:01:10
        assertThat(sales.readValuesToList()).hasSize(2);
    }

    @Test
    void enriqueceCadaPedidoConElStockActual() {
        order("o1", "sku-1", 1, T0);                                           // aún no hay stock conocido
        inventory.pipeInput("sku-1", new InventoryItem("sku-1", 42, T0), T0.plusSeconds(1));
        order("o2", "sku-1", 1, T0.plusSeconds(2));

        List<EnrichedOrder> out = enriched.readValuesToList();
        assertThat(out).extracting(EnrichedOrder::stockAtOrderTime).containsExactly(null, 42);
    }

    @Test
    void emiteAlertaCuandoElStockBajaDelUmbral() {
        inventory.pipeInput("sku-1", new InventoryItem("sku-1", 50, T0), T0);
        inventory.pipeInput("sku-1", new InventoryItem("sku-1", 19, T0), T0.plusSeconds(1));

        List<LowStockAlert> out = alerts.readValuesToList();
        assertThat(out).singleElement().satisfies(a -> {
            assertThat(a.productId()).isEqualTo("sku-1");
            assertThat(a.stock()).isEqualTo(19);
        });
    }
}
