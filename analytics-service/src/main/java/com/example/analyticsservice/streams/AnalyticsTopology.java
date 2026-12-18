package com.example.analyticsservice.streams;

import com.example.analyticsservice.model.EnrichedOrder;
import com.example.analyticsservice.model.InventoryItem;
import com.example.analyticsservice.model.LowStockAlert;
import com.example.analyticsservice.model.Order;
import com.example.analyticsservice.model.ProductSales;
import com.example.analyticsservice.model.SalesWindow;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.Joined;
import org.apache.kafka.streams.kstream.KGroupedStream;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.WindowStore;
import org.springframework.kafka.support.serializer.JacksonJsonSerde;

import java.time.Duration;
import java.time.Instant;

/**
 * La topología de analytics-service. Es una clase normal, sin Spring: así el test la prueba con
 * TopologyTestDriver sin arrancar nada (ver AnalyticsTopologyTest).
 *
 * <pre>
 *  orders (KStream, clave productId)
 *    ├─ filter cantidad > 0
 *    ├─ groupByKey ─ aggregate ─────────────────────────────▶ store "units-sold-store"   (KTable, total por producto)
 *    ├─ groupByKey ─ ventana 1 min ─ aggregate ─────────────▶ store "sales-per-minute-store"
 *    │                                       └─ toStream ───▶ topic "product-sales-1m"
 *    └─ leftJoin(inventory KTable) ─────────────────────────▶ topic "orders-enriched"
 *
 *  inventory-changes (KTable, clave productId) ─────────────▶ store "inventory-store"
 *    └─ toStream ─ filter stock < 20 ─ mapValues ───────────▶ topic "low-stock-alerts"
 * </pre>
 *
 * Todo está co-particionado: orders e inventory-changes tienen 3 particiones y la misma clave (productId),
 * así que el join no necesita repartición. Los nombres explícitos (Named, Materialized.as) hacen que la
 * topología sea legible en GET /api/analytics/topology y que se pueda evolucionar sin romper el estado.
 */
public final class AnalyticsTopology {

    public static final String ORDERS = "orders";
    public static final String INVENTORY = "inventory-changes";
    public static final String SALES_1M = "product-sales-1m";
    public static final String ENRICHED = "orders-enriched";
    public static final String LOW_STOCK = "low-stock-alerts";

    public static final String UNITS_STORE = "units-sold-store";
    public static final String SALES_STORE = "sales-per-minute-store";
    public static final String INVENTORY_STORE = "inventory-store";

    public static final int LOW_STOCK_THRESHOLD = 20;
    public static final Duration WINDOW = Duration.ofMinutes(1);
    /** Periodo de gracia: se aceptan pedidos que llegan hasta 10 s tarde a su ventana. */
    public static final Duration GRACE = Duration.ofSeconds(10);

    private AnalyticsTopology() {
    }

    public static <T> Serde<T> json(Class<T> type) {
        return new JacksonJsonSerde<>(type).noTypeInfo();
    }

    public static KStream<String, Order> build(StreamsBuilder builder) {
        Serde<String> keys = Serdes.String();
        Serde<Order> orderSerde = json(Order.class);
        Serde<InventoryItem> inventorySerde = json(InventoryItem.class);

        // 1. Fuente: los pedidos. Descartamos los inválidos (null si no se pudo leer, o cantidad <= 0).
        KStream<String, Order> orders = builder
                .stream(ORDERS, Consumed.with(keys, orderSerde).withName("orders-source"))
                .filter((productId, order) -> order != null && order.quantity() > 0, Named.as("only-valid-orders"));

        // La clave ya es productId: groupByKey NO reparticiona (groupBy con otra clave sí lo haría).
        KGroupedStream<String, Order> byProduct = orders.groupByKey(Grouped.with("orders-by-product", keys, orderSerde));

        // 2. Agregado sin ventana: unidades vendidas en total por producto (una KTable).
        byProduct.aggregate(
                () -> 0L,
                (productId, order, total) -> total + order.quantity(),
                Named.as("sum-units"),
                Materialized.<String, Long, KeyValueStore<Bytes, byte[]>>as(UNITS_STORE)
                        .withKeySerde(keys)
                        .withValueSerde(Serdes.Long()));

        // 3. Agregado con ventana tumbling de 1 minuto (más 10 s de gracia para los rezagados).
        byProduct.windowedBy(TimeWindows.ofSizeAndGrace(WINDOW, GRACE))
                .aggregate(
                        SalesWindow::empty,
                        (productId, order, window) -> window.add(order),
                        Named.as("sales-per-minute"),
                        Materialized.<String, SalesWindow, WindowStore<Bytes, byte[]>>as(SALES_STORE)
                                .withKeySerde(keys)
                                .withValueSerde(json(SalesWindow.class)))
                // Cada actualización de la ventana sale como un evento (no solo el resultado final:
                // para eso estaría suppress(untilWindowCloses(...)), ver kafka-labs).
                .toStream(Named.as("sales-to-stream"))
                .map((windowedKey, sales) -> KeyValue.pair(windowedKey.key(), new ProductSales(
                                windowedKey.key(),
                                windowedKey.window().startTime(),
                                windowedKey.window().endTime(),
                                sales.orders(),
                                sales.units())),
                        Named.as("to-product-sales"))
                .to(SALES_1M, Produced.with(keys, json(ProductSales.class)).withName("sales-sink"));

        // 4. El stock actual por producto como tabla, a partir del topic compactado.
        KTable<String, InventoryItem> inventory = builder.table(INVENTORY,
                Consumed.with(keys, inventorySerde).withName("inventory-source"),
                Materialized.<String, InventoryItem, KeyValueStore<Bytes, byte[]>>as(INVENTORY_STORE)
                        .withKeySerde(keys)
                        .withValueSerde(inventorySerde));

        // 5. Join KStream-KTable: cada pedido se enriquece con el stock que había EN ESE MOMENTO.
        //    Ojo: inventory-service actualiza el stock DESPUÉS de leer el pedido, así que aquí se ve
        //    el stock anterior al pedido. Es una buena pregunta de entrevista sobre el tiempo en los joins.
        orders.leftJoin(inventory,
                        (order, item) -> new EnrichedOrder(order.id(), order.productId(), order.quantity(),
                                item == null ? null : item.stock()),
                        Joined.with(keys, orderSerde, inventorySerde).withName("orders-join-inventory"))
                .to(ENRICHED, Produced.with(keys, json(EnrichedOrder.class)).withName("enriched-sink"));

        // 6. Alertas: cada cambio de la tabla que deje el stock por debajo del umbral.
        inventory.toStream(Named.as("inventory-changes-stream"))
                .filter((productId, item) -> item != null && item.stock() < LOW_STOCK_THRESHOLD,
                        Named.as("only-low-stock"))
                .mapValues(item -> new LowStockAlert(item.productId(), item.stock(), LOW_STOCK_THRESHOLD, Instant.now()),
                        Named.as("to-alert"))
                .to(LOW_STOCK, Produced.with(keys, json(LowStockAlert.class)).withName("alerts-sink"));

        return orders;
    }
}
